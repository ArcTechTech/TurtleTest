-- HUD-only music speaker agent for CC: Tweaked (>= 1.100).
--
-- Install:   wget <server>/music.lua?token=<token> startup   + reboot
--
-- There is NO in-game interface: the program never reads keys, mouse or
-- shell input. Playback is driven entirely by the turtle-hud server, which
-- converts youtube/file sources to 48kHz DFPWM (pitch-shifted server-side).
--
-- Single event loop (no nested parallel/timedCall): blocking http.get calls
-- happen only on this one coroutine, so websocket messages and heartbeat
-- timers are never swallowed by a nested parallel event queue.
local WS_URL = "wss://persons-require-raleigh-compression.trycloudflare.com/music"
local TOKEN = "447004d3aa68ca41"

local args = { ... }
local CID = os.getComputerID()
local NAME = args[1] or os.getComputerLabel() or ("music-" .. tostring(CID))

local BASE = ""
local function deriveBase()
    BASE = WS_URL:gsub("^wss://", "http://"):gsub("^ws://", "http://")
                   :gsub("/music$", "")
end
deriveBase()

local CHUNK_BYTES = 16 * 1024   -- 16KiB DFPWM = 128*1024 8-bit samples (speaker max)

-- --------------------------------------------------------------- speakers --
local speakers = {}
local function rescanSpeakers()
    speakers = { peripheral.find("speaker") }
end
rescanSpeakers()

-- ------------------------------------------------------------ wake nodes --
local wakeInfo = nil
local function rescanWake()
    wakeInfo = nil
    for _, n in ipairs(peripheral.getNames()) do
        local ok, ty = pcall(peripheral.getType, n)
        if ok and type(ty) == "string" and ty:sub(1, 5) == "wake_" then
            local okw, p = pcall(peripheral.wrap, n)
            if okw and p then
                if ty == "wake_controller" then
                    local okc, nodes = pcall(p.listNodes)
                    wakeInfo = { type = ty,
                                 nodes = okc and type(nodes) == "table"
                                         and #nodes or nil }
                else
                    local okg, info = pcall(p.getInfo)
                    if okg and type(info) == "table" then
                        info.type = ty
                        wakeInfo = info
                    else
                        wakeInfo = { type = ty }
                    end
                end
                break
            end
        end
    end
end
rescanWake()

local decoder = require "cc.audio.dfpwm".make_decoder()

-- ------------------------------------------------------------ play state --
local playing = false
local wantPlay = false        -- keep trying to play across websocket drops
local curGen = nil
local vol = 1.0
local stream = nil            -- open http handle for the current track
local pending = nil           -- decoded PCM awaiting a free speaker buffer
local offset = 0              -- DFPWM bytes fed to the decoder
local tlen = 0
local tname = ""
local audioFmt = "dfpwm"      -- "dfpwm" (standard) | "mp3" (CC:HQ Speakers)
local dirtyState = true
local ws = nil
local gotWelcome = false
local outbox = {}
local logs = {}

local function push(o)
    outbox[#outbox + 1] = o
end
local function log(msg, level)
    logs[#logs + 1] = tostring(msg)
    if #logs > 30 then table.remove(logs, 1) end
    push({ t = "log", msg = tostring(msg), level = level or "info" })
end
local function pushState()
    push({
        t = "state", name = NAME, label = os.getComputerLabel(),
        kind = "music", playing = playing, gen = curGen,
        offset = offset, len = tlen, track = tname, vol = vol,
        speakers = #speakers, wake = wakeInfo,
    })
    dirtyState = false
end
local function flushOutbox()
    if not ws then return end
    while #outbox > 0 do
        local m = table.remove(outbox, 1)
        local ok = pcall(ws.send, textutils.serializeJSON(m))
        if not ok then
            table.insert(outbox, 1, m)
            return
        end
    end
end

-- ----------------------------------------------------------- transport ----
local function closeStream()
    if stream then
        pcall(stream.close)
        stream = nil
    end
end

-- HQSpeaker exposes different method names across versions; probe at runtime.
local function pickFn(sp, ...)
    for _, n in ipairs({ ... }) do
        if type(sp[n]) == "function" then return sp[n], n end
    end
    return nil
end

local function hqCall(sp, names, ...)
    local fn = pickFn(sp, table.unpack(names))
    if not fn then return nil end
    local args = table.pack(...)
    return pcall(fn, table.unpack(args, 1, args.n))
end

local HQ_STOP = { "speakerStop", "speakStop", "stop" }
local HQ_PAUSE = { "speakerPause", "speakPause" }
local HQ_RESUME = { "speakerResume", "speakResume" }
local HQ_VOL = { "speakerVolume", "speakVolume" }
local HQ_ISPLAY = { "speakerIsPlaying", "speakIsPlaying" }
local HQ_PROGRESS = { "speakerProgress", "speakProgress" }
local HQ_PLAY = { "speakerPlay", "speakMp3", "speakAudio", "speakOgg", "speakFile" }

local function hqStopAll()
    for _, sp in ipairs(speakers) do hqCall(sp, HQ_STOP) end
end

local function silenceSpeakers()
    hqStopAll()
    for _, sp in ipairs(speakers) do pcall(sp.stop) end
end

local function hqPlay(data)
    local okAny = false
    local errs = {}
    for _, sp in ipairs(speakers) do
        local fn, fname = pickFn(sp, table.unpack(HQ_PLAY))
        if not fn then
            errs[#errs + 1] = peripheral.getName(sp) .. ": no " ..
                tostring(HQ_PLAY[1]) .. " function"
        else
            local ok, res = pcall(fn, data, vol)
            if ok and res ~= false then
                okAny = true
            else
                errs[#errs + 1] = peripheral.getName(sp) .. ": " .. tostring(res)
            end
        end
    end
    if not okAny then
        log("HQ play failed: " .. table.concat(errs, "; ") ..
            " (HQSpeaker needs the speaker directly attached, not via a wired modem)",
            "error")
        return false
    end
    return true
end

local function haltPlayback()
    playing = false
    wantPlay = false
    pending = nil
    closeStream()
    silenceSpeakers()
    dirtyState = true
end

local function suspendPlayback()
    -- Websocket dropped: silence hardware but remember we were playing so
    -- the next session resumes from `offset`.
    pending = nil
    closeStream()
    silenceSpeakers()
end

local function tryOpenStream(from)
    closeStream()
    pending = nil
    local url = BASE .. "/music/stream?token=" ..
        textutils.urlEncode(TOKEN) .. "&from=" .. tostring(from)
    local ok, h = pcall(http.get, url)
    if not ok or not h then
        if from == 0 then
            log("stream open failed: " .. tostring(h), "warn")
        end
        return false
    end
    stream = h
    decoder = require "cc.audio.dfpwm".make_decoder()
    playing = true
    dirtyState = true
    return true
end

local function endOfStream()
    closeStream()
    pending = nil
    playing = false
    dirtyState = true
    if wantPlay and tlen > 0 and offset < tlen then
        log("stream ended early at " .. offset .. "/" .. tlen .. " - retrying",
            "warn")
        -- wantPlay stays true; next loop tick reopens at `offset`
    else
        wantPlay = false
    end
end

--- Non-blocking audio pump: read one chunk, decode, and offer PCM to each
--- speaker. If a speaker's buffer is full, keep `pending` and retry on the
--- next event (normally speaker_audio_empty). No waiting loops, no event loss.
local function pumpAudio()
    if audioFmt == "mp3" then return end   -- HQSpeaker manages its own queue
    if not playing or not stream then return end
    if not pending then
        local chunk = stream.read(CHUNK_BYTES)
        if not chunk or #chunk == 0 then
            endOfStream()
            return
        end
        offset = offset + #chunk
        pending = { gen = curGen, pcm = decoder(chunk) }
        dirtyState = true
    end
    if pending.gen ~= curGen then pending = nil; return end
    local busy = false
    for _, sp in ipairs(speakers) do
        local ok, queued = pcall(sp.playAudio, pending.pcm, vol)
        if not ok then
            log("speaker: " .. tostring(queued), "error")
        elseif not queued then
            busy = true
        end
    end
    if not busy then pending = nil end
end

-- ----------------------------------------------------------- commands ----
local function handleCmd(cmd, a)
    a = a or {}
    if cmd == "music_sync" then
        haltPlayback()
        decoder = require "cc.audio.dfpwm".make_decoder()
        curGen = tonumber(a.gen) or os.clock()
        tlen = tonumber(a.len) or 0
        tname = tostring(a.name or "")
        vol = tonumber(a.vol) or vol
        offset = 0
        audioFmt = (a.fmt == "mp3") and "mp3" or "dfpwm"
        if #speakers == 0 then rescanSpeakers() end
        if #speakers == 0 then
            return false, "no speakers attached"
        end
        if audioFmt == "mp3" then
            -- CC:HQ Speakers mode: hand it the whole encoded MP3 buffer.
            -- It decodes at high quality and manages its own playback queue.
            local url = BASE .. "/music/stream?token=" ..
                textutils.urlEncode(TOKEN) .. "&from=0"
            local ok, h = pcall(http.get, url)
            if not ok or not h then
                return false, "HQ audio fetch failed: " .. tostring(h)
            end
            local data, rerr = h.readAll()
            pcall(h.close)
            if not data or #data == 0 then
                return false, "HQ audio empty: " .. tostring(rerr)
            end
            if not hqPlay(data) then
                return false, "HQSpeaker play failed (see agent log)"
            end
            playing = true
            wantPlay = false
            dirtyState = true
            return true, "playing " .. tname .. " (HQ)"
        end
        wantPlay = true
        tryOpenStream(0)
        return true, "playing " .. tname
    elseif cmd == "music_pause" then
        if audioFmt == "mp3" then
            local any = false
            for _, sp in ipairs(speakers) do
                local ok, res = hqCall(sp, HQ_PAUSE)
                if ok then any = true end
            end
            if not any then hqStopAll() end
            playing = false
            dirtyState = true
            return true, "paused HQ Speaker"
        end
        haltPlayback()
        return true, "paused at byte " .. tostring(offset)
    elseif cmd == "music_resume" then
        if tlen == 0 then return false, "no track loaded" end
        if playing then return true, "already playing" end
        if audioFmt == "mp3" then
            local any = false
            for _, sp in ipairs(speakers) do
                local ok = hqCall(sp, HQ_RESUME)
                if ok then any = true end
            end
            playing = any or true
            dirtyState = true
            return true, "resumed HQ Speaker"
        end
        if offset >= tlen then
            decoder = require "cc.audio.dfpwm".make_decoder()
            offset = 0
        end
        wantPlay = true
        tryOpenStream(offset)
        return true, "resumed at byte " .. tostring(offset)
    elseif cmd == "music_stop" then
        haltPlayback()
        audioFmt = "dfpwm"
        decoder = require "cc.audio.dfpwm".make_decoder()
        offset = 0
        curGen = nil
        return true, "stopped"
    elseif cmd == "music_vol" then
        local v = tonumber(a.vol)
        if not v then return false, "need vol" end
        vol = math.max(0, math.min(3, v))
        if audioFmt == "mp3" then
            for _, sp in ipairs(speakers) do hqCall(sp, HQ_VOL, vol) end
        end
        dirtyState = true
        return true, "volume " .. string.format("%.2f", vol)
    elseif cmd == "music_pitch" then
        -- Pitch is applied server-side during DFPWM conversion (tempo is
        -- preserved); the server also resyncs this agent after re-encoding.
        return true, "pitch handled server-side"
    elseif cmd == "music_scan" then
        rescanSpeakers()
        dirtyState = true
        return true, #speakers .. " speaker(s) attached"
    elseif cmd == "stop" then
        haltPlayback()
        return true, "stopping"
    end
    return false, "unknown command: " .. tostring(cmd)
end

local function handleMessage(raw)
    local m = textutils.unserializeJSON(raw)
    if not m or type(m) ~= "table" then return end
    if m.t == "cmd" then
        local ok, msg = pcall(handleCmd, m.cmd, m.args)
        if not ok then ok, msg = false, tostring(msg) end
        push({ t = "result", seq = m.seq, ok = ok and true or false,
               msg = msg or "" })
        if not ok then
            log(tostring(m.cmd) .. ": " .. tostring(msg), "warn")
        end
        flushOutbox()
    elseif m.t == "welcome" then
        gotWelcome = true
        dirtyState = true
        pushState()
        flushOutbox()
        log("connected as " .. tostring(m.name or NAME), "ok")
    elseif m.t == "error" then
        error(tostring(m.msg), 0)
    end
end

-- ---------------------------------------------------------- self-heal -----
local INSTALL_URL =
    "https://raw.githubusercontent.com/ArcTechTech/TurtleTest/main/music.lua"

local function refreshEndpoint()
    local ok, h = pcall(http.get, INSTALL_URL)
    if not ok or not h then return false end
    local okR, body = pcall(h.readAll)
    pcall(h.close)
    if not okR or not body then return false end
    local u = body:match('local%s+WS_URL%s*=%s*"([^"]+)"')
    local t = body:match('local%s+TOKEN%s*=%s*"([^"]+)"')
    local changed = false
    if u and u ~= "wss://persons-require-raleigh-compression.trycloudflare.com/music" and u ~= WS_URL then
        WS_URL = u
        changed = true
    end
    if t and t ~= "447004d3aa68ca41" and t ~= TOKEN then
        TOKEN = t
        changed = true
    end
    if changed then
        deriveBase()
        log("endpoint refreshed -> " .. WS_URL, "ok")
        print("endpoint refreshed -> " .. WS_URL)
    end
    return changed
end

-- ------------------------------------------------------------------ run --
print("Music agent starting...")
print("server: " .. WS_URL)

local backoff = 1
while true do
    local ok, err = pcall(function()
        gotWelcome = false
        local w, cerr = http.websocket(WS_URL)
        if not w then error(tostring(cerr), 0) end
        ws = w
        pcall(ws.send, textutils.serializeJSON(
            { t = "hello", token = TOKEN, name = NAME, cid = CID, ver = 1,
              kind = "music" }))

        -- Wait for welcome (no audio yet)
        local wt = os.startTimer(15)
        while not gotWelcome do
            local ev = { os.pullEvent() }
            local e = ev[1]
            if e == "websocket_message" and ev[2] == WS_URL then
                handleMessage(ev[3])
            elseif (e == "websocket_closed" or e == "websocket_failure") and
                    ev[2] == WS_URL then
                error("connection closed")
            elseif e == "timer" and ev[2] == wt then
                error("welcome timeout")
            end
        end

        -- Main single-coroutine event loop
        local hb = os.startTimer(1)
        local tick = 0
        while true do
            local ev = { os.pullEvent() }
            local e = ev[1]
            if e == "websocket_message" and ev[2] == WS_URL then
                handleMessage(ev[3])
            elseif (e == "websocket_closed" or e == "websocket_failure") and
                    ev[2] == WS_URL then
                return
            elseif e == "timer" and ev[2] == hb then
                tick = tick + 1
                if #speakers == 0 then rescanSpeakers() end
                if tick % 10 == 0 then rescanWake() end
                if audioFmt == "mp3" and playing then
                    -- HQSpeaker owns playback; poll its status for the HUD.
                    local alive = false
                    for _, sp in ipairs(speakers) do
                        local ok, res = hqCall(sp, HQ_ISPLAY)
                        if ok and res then alive = true end
                        local okp, prog = hqCall(sp, HQ_PROGRESS)
                        if okp and type(prog) == "number" then
                            offset = math.floor(prog * 6000)
                        end
                    end
                    if not alive then
                        playing = false
                        offset = tlen
                    end
                    dirtyState = true
                end
                if dirtyState or playing or tick % 10 == 0 then
                    pushState()
                end
                flushOutbox()
                -- Reopen the audio stream after a tunnel/websocket drop
                if wantPlay and not stream and tlen > 0 and offset < tlen then
                    tryOpenStream(offset)
                end
                hb = os.startTimer(1)
            end
            pumpAudio()
        end
    end)

    suspendPlayback()
    if ws then pcall(ws.close) end
    ws = nil
    outbox = {}
    if gotWelcome then
        backoff = 1
        sleep(0.5)
    else
        refreshEndpoint()
        printError(tostring(err or "connection closed"))
        log("disconnected: " .. tostring(err or "connection closed"), "error")
        sleep(backoff)
        backoff = math.min(backoff * 2, 10)
    end
end
