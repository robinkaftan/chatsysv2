const STORAGE_KEY = "chatsysv2_state_v5";
const CLIENT_ID = `peer_${Math.random().toString(36).slice(2, 10)}_${Date.now().toString(36)}`;
const SPEAKING_THRESHOLD = 0.025;
const PUBLIC_ROOMS = ["Public 1", "Public 2", "Public 3"];
const MAX_IMAGE_DATA_URL_LENGTH = 900000;

const P2P_SERVERS = [
    { id: "peerjs_cloud", host: "0.peerjs.com", port: 443, path: "/", key: "peerjs", secure: true },
    { id: "peerjs_alt", host: "peerjs-server.herokuapp.com", port: 443, path: "/", key: "peerjs", secure: true },
    { id: "peerjs_local", host: "localhost", port: 9000, path: "/peerjs", key: "peerjs", secure: false }
];

const MQTT_BROKERS = [
    { id: "emqx", url: "wss://broker.emqx.io:8084/mqtt" },
    { id: "hivemq", url: "wss://broker.hivemq.com:8884/mqtt" },
    { id: "mosquitto", url: "wss://test.mosquitto.org:8081/mqtt" }
];

const NTFY_SERVERS = [
    { id: "ntfy_main", base: "https://ntfy.sh" }
];

const defaultState = {
    username: "",
    currentRoom: "",
    favoriteRooms: [],
    publicCounts: {
        "Public 1": 0,
        "Public 2": 0,
        "Public 3": 0
    },
    rooms: {
        "Public 1": { users: [], vcUsers: [], messages: [], password: "", maxUsers: 0, creatorAnon: false, hostId: "" },
        "Public 2": { users: [], vcUsers: [], messages: [], password: "", maxUsers: 0, creatorAnon: false, hostId: "" },
        "Public 3": { users: [], vcUsers: [], messages: [], password: "", maxUsers: 0, creatorAnon: false, hostId: "" }
    }
};

function loadState() {
    const fresh = structuredClone(defaultState);
    try {
        const raw = localStorage.getItem(STORAGE_KEY);
        if (!raw) return fresh;
        const parsed = JSON.parse(raw);
        if (Array.isArray(parsed?.favoriteRooms)) {
            fresh.favoriteRooms = parsed.favoriteRooms
                .filter(r => typeof r === "string" && r.trim())
                .map(r => r.trim().slice(0, 20));
        }
    } catch { }
    return fresh;
}

let state = loadState();
let hasLoggedIn = false;
let inCall = false;
let muted = false;
let forceMuted = false;
let speaking = false;
let loadingTimer = null;
let pendingRoomName = null;
let pendingJoinResolver = null;
let roomHostId = null;
let myRoomToken = "";
let hostFailoverTimer = null;
let sessionCloseTimer = null;
let sessionClosing = false;
let pendingImageDataUrl = "";
let msgInputBoxEl = null;
let msgInputBackdropEl = null;
let pendingImagePreviewEl = null;
let ntfyBackoffUntil = 0;

const knownRoomMeta = new Map();
const roomCryptoKeyCache = new Map();
const blockedMessageUsers = new Set();
const forceMutedVoiceUsers = new Set();
const authorizedRoomMembers = new Map();

let micStream = null;
let audioCtx = null;
let analyserNode = null;
let meterBuffer = null;
let meterTimer = null;
let lastBroadcastSpeaking = false;

const seenPackets = new Map();
const transportStatus = {
    emqx: "connecting",
    hivemq: "connecting",
    mosquitto: "connecting",
    ntfy_main: "connecting"
};
P2P_SERVERS.forEach(srv => {
    transportStatus[srv.id] = "connecting";
});

let lastPacketInfo = "No packets received yet";
const p2pInstances = new Map();
const peerConnections = new Map();
const knownPeerIds = new Set();
const mqttClients = new Map();
const ntfyStreams = [];
let heartbeatInterval = null;
const onlinePeersByRoom = new Map();

const sections = {
    login: document.getElementById("login"),
    idEntry: document.getElementById("idEntry"),
    loading: document.getElementById("loading"),
    room: document.getElementById("room")
};

const overlaysSection = document.getElementById("overlays");
const dataManagementPopup = document.getElementById("dataManagement");
const roomPasswordPopup = document.getElementById("roomPassword");
const createRoomPopup = document.getElementById("createRoom");
const roomWarningsPopup = document.getElementById("roomWarnings");
const settingsPopup = document.getElementById("settingsPopup");

const isRoomMadeByAnonEl = document.getElementById("isRoomMadeByAnon");
const isRoomPasswordlessEl = document.getElementById("isRoomPasswordless");
const roomHasManyUsersEl = document.getElementById("roomHasManyUsers");
const confirmRoomWarningBtn = document.getElementById("confirmRoomWarningBtn") || roomWarningsPopup?.querySelector(".popup-input-btn") || null;

const roomPasswordInput = document.getElementById("roomPasswordInput");
const enterRoomPasswordBtn = document.getElementById("enterRoomPassword");
const createRoomPasswordInput = document.getElementById("createRoomPasswordInput");
const createRoomMaxUsersInput = document.getElementById("createRoomMaxUsersInput");
const createRoomBtn = createRoomPopup?.querySelector("#createRoomBtn") || document.getElementById("createRoomBtn");

const usernameDisplay = document.getElementById("usernameDisplay");
const welcomeUsernameDisplay = document.getElementById("welcomeUsernameDisplay");
const loginUsernameInput = document.getElementById("loginUsernameInput");
const loginSubmitBtn = document.getElementById("loginSubmitBtn");
const anonLoginBtn = document.getElementById("anonLoginBtn");

const roomIdInput = document.getElementById("roomIdInput");
const joinCreateRoomBtn = document.getElementById("joinCreateRoomBtn");
const joinPublic1Btn = document.getElementById("joinPublic1Btn");
const joinPublic2Btn = document.getElementById("joinPublic2Btn");
const joinPublic3Btn = document.getElementById("joinPublic3Btn");

const loadingStatus = document.getElementById("loadingStatus");
const cancelLoadingBtn = document.getElementById("cancelLoadingBtn");

const roomIDDisplay = document.getElementById("roomIDDisplay");
const userListEl = document.getElementById("userList");
const vcUserListEl = document.getElementById("vcUserList");
const messagesEl = document.querySelector(".messages");
const msgboxEl = document.querySelector(".msgbox");
const msgInputEl = document.querySelector(".msginput");
const msgSendBtn = document.querySelector(".msgsend");
const imgAttachBtn = document.querySelector(".imgattach");
const callControlBtn = document.getElementById("callControlBtn");
const muteControlBtn = document.getElementById("muteControlBtn");
const pickupIcon = document.getElementById("pickup");
const hangupIcon = document.getElementById("hangup");
const unmuteIcon = document.getElementById("unmute");
const muteIcon = document.getElementById("mute");

const imageFileInput = document.createElement("input");
imageFileInput.type = "file";
imageFileInput.accept = "image/*";
imageFileInput.hidden = true;
document.body.appendChild(imageFileInput);

const voiceCalls = new Map();
const remoteAudioEls = new Map();
const pendingIncomingCalls = [];

function getLocalPeerIds() {
    const ids = new Set();
    for (const entry of p2pInstances.values()) {
        if (entry?.peer?.id) {
            ids.add(entry.peer.id);
        }
    }
    return ids;
}

function isLocalPeerId(peerId) {
    if (!peerId) return false;
    return getLocalPeerIds().has(peerId);
}

function getOrCreateRemoteAudio(remotePeerId, senderId = "", senderName = "") {
    let audioEl = remoteAudioEls.get(remotePeerId);
    if (!audioEl) {
        audioEl = document.createElement("audio");
        audioEl.autoplay = true;
        audioEl.playsInline = true;
        audioEl.dataset.peerId = remotePeerId;
        document.body.appendChild(audioEl);
        remoteAudioEls.set(remotePeerId, audioEl);
    }
    audioEl.muted = isVoiceForceMuted(senderId, senderName);
    return audioEl;
}

function attachVoiceCallHandlers(call) {
    if (!call || !call.peer || isLocalPeerId(call.peer)) return;
    const remotePeerId = call.peer;
    const existing = voiceCalls.get(remotePeerId);
    if (existing && existing !== call) {
        try {
            existing.close();
        } catch { }
    }
    voiceCalls.set(remotePeerId, call);

    call.on("stream", remoteStream => {
        if (!remoteStream) return;
        const audioEl = getOrCreateRemoteAudio(remotePeerId);
        audioEl.srcObject = remoteStream;
        audioEl.play().catch(() => { });
    });

    call.on("close", () => {
        if (voiceCalls.get(remotePeerId) === call) {
            voiceCalls.delete(remotePeerId);
        }
        const audioEl = remoteAudioEls.get(remotePeerId);
        if (audioEl) {
            audioEl.srcObject = null;
            audioEl.remove();
            remoteAudioEls.delete(remotePeerId);
        }
    });

    call.on("error", () => {
        if (voiceCalls.get(remotePeerId) === call) {
            voiceCalls.delete(remotePeerId);
        }
    });
}

function callRoomPeer(remotePeerId) {
    if (!inCall || !micStream || !remotePeerId || isLocalPeerId(remotePeerId)) {
        return;
    }
    if (voiceCalls.has(remotePeerId)) return;

    for (const entry of p2pInstances.values()) {
        const peer = entry?.peer;
        if (!peer || peer.destroyed || !peer.open) continue;
        try {
            const call = peer.call(remotePeerId, micStream, {
                metadata: {
                    room: state.currentRoom,
                    senderId: CLIENT_ID,
                    senderName: getActiveUsername()
                }
            });
            if (call) {
                attachVoiceCallHandlers(call);
                break;
            }
        } catch { }
    }
}

function answerPendingVoiceCalls() {
    if (!micStream) return;
    while (pendingIncomingCalls.length > 0) {
        const call = pendingIncomingCalls.shift();
        if (!call) continue;
        attachVoiceCallHandlers(call);
        try {
            call.answer(micStream);
        } catch { }
    }
}

function stopAllVoiceCalls() {
    while (pendingIncomingCalls.length > 0) {
        const call = pendingIncomingCalls.shift();
        try {
            call?.close();
        } catch { }
    }
    for (const call of voiceCalls.values()) {
        try {
            call.close();
        } catch { }
    }
    voiceCalls.clear();
    for (const audioEl of remoteAudioEls.values()) {
        audioEl.srcObject = null;
        audioEl.remove();
    }
    remoteAudioEls.clear();
}

function getAuthorizedMap(roomName) {
    if (!authorizedRoomMembers.has(roomName)) {
        authorizedRoomMembers.set(roomName, new Map());
    }
    return authorizedRoomMembers.get(roomName);
}

function issueSessionToken(roomName, senderId) {
    return `${roomName}:${senderId}:${Math.random().toString(36).slice(2, 12)}:${Date.now().toString(36)}`;
}

function syncMsgInputHeight() {
    if (!msgInputEl) return;
    msgInputEl.style.height = "1.5rem";
    if (msgInputEl.scrollHeight > msgInputEl.clientHeight) {
        msgInputEl.style.height = `${Math.min(msgInputEl.scrollHeight, 160)}px`;
    }
}

function ensureMsgInputBox() {
    if (!msgboxEl || !msgInputEl) return null;
    if (msgInputBoxEl) return msgInputBoxEl;
    msgInputBoxEl = document.createElement("div");
    msgInputBoxEl.className = "msginput-box";
    msgboxEl.insertBefore(msgInputBoxEl, msgInputEl);
    msgInputBoxEl.appendChild(msgInputEl);
    return msgInputBoxEl;
}

function setupInputMentionOverlay() {
    const box = ensureMsgInputBox();
    if (!box || !msgInputEl || msgInputBackdropEl) return;
    msgInputBackdropEl = document.createElement("div");
    msgInputBackdropEl.className = "msginput-backdrop";
    msgInputBackdropEl.setAttribute("aria-hidden", "true");
    box.insertBefore(msgInputBackdropEl, msgInputEl);
    msgInputEl.classList.add("has-mention-backdrop");

    const syncBackdrop = () => {
        syncMsgInputHeight();
        if (!msgInputBackdropEl) return;
        const knownNames = getKnownUsernamesForRoom(state.currentRoom);
        renderTextWithMentions(msgInputBackdropEl, msgInputEl.value, knownNames, true);
        msgInputBackdropEl.style.width = `${msgInputEl.offsetWidth}px`;
        msgInputBackdropEl.style.height = `${msgInputEl.offsetHeight}px`;
        msgInputBackdropEl.scrollTop = msgInputEl.scrollTop;
        msgInputBackdropEl.scrollLeft = msgInputEl.scrollLeft;
    };

    msgInputEl.addEventListener("input", syncBackdrop);
    msgInputEl.addEventListener("scroll", () => {
        if (!msgInputBackdropEl) return;
        msgInputBackdropEl.scrollTop = msgInputEl.scrollTop;
        msgInputBackdropEl.scrollLeft = msgInputEl.scrollLeft;
    });
    if (typeof ResizeObserver !== "undefined") {
        new ResizeObserver(syncBackdrop).observe(msgInputEl);
    }
    syncBackdrop();
}

function updateInputMentionOverlay() {
    syncMsgInputHeight();
    if (!msgInputBackdropEl || !msgInputEl) return;
    const knownNames = getKnownUsernamesForRoom(state.currentRoom);
    renderTextWithMentions(msgInputBackdropEl, msgInputEl.value, knownNames, true);
    msgInputBackdropEl.style.width = `${msgInputEl.offsetWidth}px`;
    msgInputBackdropEl.style.height = `${msgInputEl.offsetHeight}px`;
    msgInputBackdropEl.scrollTop = msgInputEl.scrollTop;
    msgInputBackdropEl.scrollLeft = msgInputEl.scrollLeft;
}

function removePendingImagePreview() {
    if (pendingImagePreviewEl) {
        pendingImagePreviewEl.remove();
        pendingImagePreviewEl = null;
    }
}

function renderPendingImagePreview() {
    const safeImg = sanitizeImageSrc(pendingImageDataUrl);
    if (!safeImg) {
        removePendingImagePreview();
        return;
    }
    const box = ensureMsgInputBox();
    if (!box) return;

    if (!pendingImagePreviewEl) {
        pendingImagePreviewEl = document.createElement("div");
        pendingImagePreviewEl.className = "msgbox-image-preview";
        box.insertBefore(pendingImagePreviewEl, box.firstChild);
    }

    pendingImagePreviewEl.innerHTML = "";

    const imgEl = document.createElement("img");
    imgEl.className = "msgbox-preview-img";
    imgEl.src = safeImg;
    imgEl.alt = "";

    const removeBtn = document.createElement("button");
    removeBtn.type = "button";
    removeBtn.className = "msgbox-preview-remove";
    removeBtn.textContent = "×";
    removeBtn.setAttribute("aria-label", "Remove attached image");
    removeBtn.addEventListener("click", () => {
        pendingImageDataUrl = "";
        renderPendingImagePreview();
        updateInputMentionOverlay();
    });

    pendingImagePreviewEl.appendChild(imgEl);
    pendingImagePreviewEl.appendChild(removeBtn);
    updateInputMentionOverlay();
}

const manageDataBtn = document.getElementById("manageDataBtn");
const switchRoomBtn = document.getElementById("switchRoomBtn");
const changeNameBtn = document.getElementById("changeNameBtn");
const settingsBtn = document.getElementById("settingsBtn");
const dataSummaryText = document.getElementById("dataSummaryText");
const transportStatusText = document.getElementById("transportStatusText");
const clearDataBtn = dataManagementPopup?.querySelector("#clearDataBtn") || document.getElementById("clearDataBtn");
const toggleFavRoomBtn = document.getElementById("toggleFavRoomBtn");
const leaveCurrentRoomBtn = document.getElementById("leaveCurrentRoomBtn");
const clearChatBtn = document.getElementById("clearChatBtn");

const favRoomsOnlineNotice = document.getElementById("favRoomsOnlineNotice");
const favRoomsOnlineCount = document.getElementById("favRoomsOnlineCount");
const favRoomsOnlineS = document.getElementById("favRoomsOnlineS");
const favRoomsDropdown = document.getElementById("favRoomsDropdown");

function isPublicRoom(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    return PUBLIC_ROOMS.includes(clean);
}

function isOtherUser(userId, userName) {
    if (userId && userId !== CLIENT_ID) return true;
    if (!userId && userName && userName !== getActiveUsername()) return true;
    return false;
}

function isMessageBlocked(userId, userName) {
    if (!isOtherUser(userId, userName)) return false;
    return (userId ? blockedMessageUsers.has(userId) : false) || (userName ? blockedMessageUsers.has(`name:${userName}`) : false);
}

function isVoiceForceMuted(userId, userName) {
    if (!isOtherUser(userId, userName)) return false;
    return (userId ? forceMutedVoiceUsers.has(userId) : false) || (userName ? forceMutedVoiceUsers.has(`name:${userName}`) : false);
}

function toggleMessageBlockUser(userId, userName) {
    if (!isOtherUser(userId, userName)) return;

    const currentlyBlocked = isMessageBlocked(userId, userName);
    if (currentlyBlocked) {
        if (userId) blockedMessageUsers.delete(userId);
        if (userName) blockedMessageUsers.delete(`name:${userName}`);
    } else {
        if (userId) blockedMessageUsers.add(userId);
        if (userName) blockedMessageUsers.add(`name:${userName}`);
    }

    if (state.currentRoom) {
        rebuildRoomParticipants(state.currentRoom);
    }
    renderRoom();
}

function toggleVoiceForceMuteUser(userId, userName) {
    if (!isOtherUser(userId, userName)) return;

    const currentlyMuted = isVoiceForceMuted(userId, userName);
    if (currentlyMuted) {
        if (userId) forceMutedVoiceUsers.delete(userId);
        if (userName) forceMutedVoiceUsers.delete(`name:${userName}`);
    } else {
        if (userId) forceMutedVoiceUsers.add(userId);
        if (userName) forceMutedVoiceUsers.add(`name:${userName}`);
    }

    for (const [remotePeerId, audioEl] of remoteAudioEls.entries()) {
        const peerInfo = state.currentRoom ? onlinePeersByRoom.get(state.currentRoom)?.get(remotePeerId) : null;
        audioEl.muted = isVoiceForceMuted(remotePeerId, peerInfo?.name || "");
    }

    const nextMuted = !currentlyMuted;
    for (const roomPeers of onlinePeersByRoom.values()) {
        if (userId && roomPeers.has(userId)) {
            const peerInfo = roomPeers.get(userId);
            peerInfo.forceMuted = nextMuted;
            if (nextMuted) {
                peerInfo.speaking = false;
            }
        } else if (userName) {
            for (const peerInfo of roomPeers.values()) {
                if (peerInfo.name === userName) {
                    peerInfo.forceMuted = nextMuted;
                    if (nextMuted) {
                        peerInfo.speaking = false;
                    }
                }
            }
        }
    }

    if (state.currentRoom) {
        rebuildRoomParticipants(state.currentRoom);
    }
    renderRoom();
}

function escapeRegExp(str) {
    return str.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function getKnownUsernamesForRoom(roomName) {
    const names = new Set();
    const me = getActiveUsername();
    if (me) names.add(me);
    const clean = (roomName || "").trim().slice(0, 20);
    if (clean) {
        const roomUsers = state.rooms[clean]?.users || [];
        roomUsers.forEach(u => {
            const n = typeof u === "object" && u !== null ? u.name : String(u || "");
            if (n.trim()) names.add(n.trim());
        });
        const peerMap = onlinePeersByRoom.get(clean);
        if (peerMap) {
            for (const info of peerMap.values()) {
                if (info?.name) names.add(info.name);
            }
        }
    }
    return Array.from(names).sort((a, b) => b.length - a.length);
}

function buildMentionRegex(names) {
    if (!Array.isArray(names) || names.length === 0) return null;
    const pattern = names.map(n => escapeRegExp(n)).join("|");
    return new RegExp(`(^|[^\\w@])@(${pattern})(?=$|[^\\w-])`, "gi");
}

function messageMentionsUsername(text, targetUsername, knownNames) {
    if (!text || !targetUsername) return false;
    const regex = buildMentionRegex(knownNames && knownNames.length ? knownNames : [targetUsername]);
    if (!regex) return false;
    const targetLower = targetUsername.toLowerCase();
    let match;
    while ((match = regex.exec(String(text))) !== null) {
        if ((match[2] || "").toLowerCase() === targetLower) {
            return true;
        }
    }
    return false;
}

function renderTextWithMentions(container, text, knownNames, trailingNewlineSpacer = false) {
    container.innerHTML = "";
    const str = String(text || "");
    const regex = buildMentionRegex(knownNames);
    const lines = str.split("\n");

    lines.forEach((line, lineIdx) => {
        if (!regex) {
            container.appendChild(document.createTextNode(line));
        } else {
            regex.lastIndex = 0;
            let lastIdx = 0;
            let match;
            while ((match = regex.exec(line)) !== null) {
                const prefix = match[1] || "";
                const matchedName = match[2] || "";
                const mentionStart = match.index + prefix.length;
                if (mentionStart > lastIdx) {
                    container.appendChild(document.createTextNode(line.slice(lastIdx, mentionStart)));
                }
                const mentionSpan = document.createElement("span");
                mentionSpan.className = "mention";
                mentionSpan.textContent = `@${matchedName}`;
                container.appendChild(mentionSpan);
                lastIdx = mentionStart + 1 + matchedName.length;
            }
            if (lastIdx < line.length) {
                container.appendChild(document.createTextNode(line.slice(lastIdx)));
            }
        }
        if (lineIdx < lines.length - 1) {
            container.appendChild(document.createElement("br"));
        }
    });

    if (trailingNewlineSpacer && str.endsWith("\n")) {
        container.appendChild(document.createTextNode(" "));
    }
}

function sanitizeImageSrc(src) {
    if (typeof src !== "string") return "";
    const trimmed = src.trim();
    if (!trimmed.startsWith("data:image/") || trimmed.length > MAX_IMAGE_DATA_URL_LENGTH) return "";
    return trimmed;
}

function fileToDataUrl(file) {
    return new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => {
            const result = typeof reader.result === "string" ? reader.result : "";
            const img = new Image();
            img.onload = () => {
                const maxSide = 640;
                let { width, height } = img;
                if (width > maxSide || height > maxSide) {
                    const scale = Math.min(maxSide / width, maxSide / height);
                    width = Math.max(1, Math.round(width * scale));
                    height = Math.max(1, Math.round(height * scale));
                }
                const canvas = document.createElement("canvas");
                canvas.width = width;
                canvas.height = height;
                const ctx = canvas.getContext("2d");
                if (!ctx) {
                    resolve(sanitizeImageSrc(result));
                    return;
                }
                ctx.drawImage(img, 0, 0, width, height);
                const compressed = canvas.toDataURL("image/jpeg", 0.72);
                resolve(sanitizeImageSrc(compressed) || sanitizeImageSrc(result));
            };
            img.onerror = () => resolve(sanitizeImageSrc(result));
            img.src = result;
        };
        reader.onerror = () => reject(new Error("read_error"));
        reader.readAsDataURL(file);
    });
}

function saveState() {
    try {
        localStorage.setItem(STORAGE_KEY, JSON.stringify({
            favoriteRooms: state.favoriteRooms || []
        }));
    } catch { }
}

function getLocalVcPayload() {
    const canSpeak = inCall && !muted && !forceMuted;
    return {
        inCall: Boolean(inCall),
        muted: Boolean(muted),
        forceMuted: Boolean(forceMuted),
        speaking: Boolean(canSpeak && speaking)
    };
}

function applyMicTrackMuteState() {
    if (!micStream) return;
    const enabled = inCall && !muted && !forceMuted;
    micStream.getAudioTracks().forEach(track => {
        track.enabled = enabled;
    });
}

function sampleMicLevel() {
    if (!inCall || muted || forceMuted || !analyserNode || !meterBuffer) {
        if (speaking) {
            speaking = false;
            renderRoom();
            broadcastPacket("presence", { vc: getLocalVcPayload() });
        }
        return;
    }

    analyserNode.getFloatTimeDomainData(meterBuffer);
    let sumSq = 0;
    for (let i = 0; i < meterBuffer.length; i++) {
        sumSq += meterBuffer[i] * meterBuffer[i];
    }
    const rms = Math.sqrt(sumSq / meterBuffer.length);
    const isSpeaking = rms > SPEAKING_THRESHOLD;

    if (isSpeaking !== speaking) {
        speaking = isSpeaking;
        renderRoom();
        if (Math.abs(Number(isSpeaking) - Number(lastBroadcastSpeaking)) === 1) {
            lastBroadcastSpeaking = isSpeaking;
            broadcastPacket("presence", { vc: getLocalVcPayload() });
        }
    }
}

async function startMicCapture() {
    stopMicCapture();
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) return;

    try {
        micStream = await navigator.mediaDevices.getUserMedia({
            audio: {
                echoCancellation: true,
                noiseSuppression: false,
                autoGainControl: true
            },
            video: false
        });
        applyMicTrackMuteState();
        answerPendingVoiceCalls();
        for (const id of knownPeerIds) {
            callRoomPeer(id);
        }

        const AudioContextCtor = window.AudioContext || window.webkitAudioContext;
        if (!AudioContextCtor) return;
        audioCtx = new AudioContextCtor();
        if (audioCtx.state === "suspended") {
            await audioCtx.resume().catch(() => { });
        }
        const source = audioCtx.createMediaStreamSource(micStream);
        analyserNode = audioCtx.createAnalyser();
        analyserNode.fftSize = 512;
        meterBuffer = new Float32Array(analyserNode.fftSize);
        source.connect(analyserNode);

        meterTimer = setInterval(sampleMicLevel, 80);
    } catch {
        muted = true;
        speaking = false;
        renderRoom();
    }
}

function stopMicCapture() {
    clearInterval(meterTimer);
    meterTimer = null;
    stopAllVoiceCalls();
    if (micStream) {
        micStream.getTracks().forEach(t => t.stop());
        micStream = null;
    }
    if (audioCtx) {
        audioCtx.close().catch(() => { });
        audioCtx = null;
    }
    analyserNode = null;
    meterBuffer = null;
    speaking = false;
    lastBroadcastSpeaking = false;
}

function showSection(targetName) {
    Object.entries(sections).forEach(([name, el]) => {
        if (!el) return;
        el.hidden = name !== targetName;
    });
}

function openOverlay(popupEl) {
    if (!popupEl || !overlaysSection) return;
    overlaysSection.hidden = false;
    [dataManagementPopup, roomPasswordPopup, createRoomPopup, roomWarningsPopup, settingsPopup].forEach(p => {
        if (p) p.hidden = p !== popupEl;
    });
    refreshOverlayInfo();
}

function closeOverlays() {
    if (overlaysSection) overlaysSection.hidden = true;
    [dataManagementPopup, roomPasswordPopup, createRoomPopup, roomWarningsPopup, settingsPopup].forEach(p => {
        if (p) p.hidden = true;
    });
    pendingRoomName = null;
    if (pendingJoinResolver) {
        const resolve = pendingJoinResolver;
        pendingJoinResolver = null;
        resolve(false);
    }
}

function getActiveUsername() {
    return (state.username || "Anonymous").slice(0, 20);
}

function roomSlug(roomName) {
    return (roomName || "Public 1")
        .toLowerCase()
        .replace(/[^a-z0-9_-]/g, "_")
        .slice(0, 32) || "public_1";
}

function bytesToBase64(bytes) {
    let bin = "";
    for (let i = 0; i < bytes.length; i++) {
        bin += String.fromCharCode(bytes[i]);
    }
    return btoa(bin);
}

function base64ToBytes(b64) {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
        bytes[i] = bin.charCodeAt(i);
    }
    return bytes;
}

function utf8ToBase64(str) {
    return bytesToBase64(new TextEncoder().encode(str));
}

async function getRoomCryptoKey(roomName) {
    const clean = (roomName || "Public 1").trim();
    if (roomCryptoKeyCache.has(clean)) {
        return roomCryptoKeyCache.get(clean);
    }
    const b64Room = utf8ToBase64(clean);
    const enc = new TextEncoder();
    const hashBuffer = await crypto.subtle.digest("SHA-256", enc.encode(`chatsysv2_room_cipher_${b64Room}`));
    const aesKey = await crypto.subtle.importKey(
        "raw",
        hashBuffer,
        { name: "AES-GCM", length: 256 },
        false,
        ["encrypt", "decrypt"]
    );
    const hmacKey = await crypto.subtle.importKey(
        "raw",
        hashBuffer,
        { name: "HMAC", hash: "SHA-256" },
        false,
        ["sign"]
    );
    const pair = { aesKey, hmacKey };
    roomCryptoKeyCache.set(clean, pair);
    return pair;
}

async function encryptRoomPayload(roomName, payloadObj) {
    const { aesKey } = await getRoomCryptoKey(roomName);
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const plaintext = new TextEncoder().encode(JSON.stringify(payloadObj || {}));
    const cipherBuf = await crypto.subtle.encrypt(
        { name: "AES-GCM", iv },
        aesKey,
        plaintext
    );
    return {
        iv: bytesToBase64(iv),
        ct: bytesToBase64(new Uint8Array(cipherBuf))
    };
}

async function decryptRoomPayload(roomName, encryptedObj) {
    if (!encryptedObj || typeof encryptedObj.iv !== "string" || typeof encryptedObj.ct !== "string") {
        return null;
    }
    try {
        const { aesKey } = await getRoomCryptoKey(roomName);
        const iv = base64ToBytes(encryptedObj.iv);
        const ct = base64ToBytes(encryptedObj.ct);
        const plainBuf = await crypto.subtle.decrypt(
            { name: "AES-GCM", iv },
            aesKey,
            ct
        );
        return JSON.parse(new TextDecoder().decode(plainBuf));
    } catch {
        return null;
    }
}

function pruneSeenPackets() {
    const now = Date.now();
    for (const [key, ts] of seenPackets.entries()) {
        if (now - ts > 120000) {
            seenPackets.delete(key);
        }
    }
}

async function computePacketTag(corePayload) {
    const canonical = JSON.stringify({
        packetId: corePayload.packetId,
        room: corePayload.room,
        senderId: corePayload.senderId,
        type: corePayload.type,
        ts: corePayload.ts,
        enc: corePayload.enc
    });
    const { hmacKey } = await getRoomCryptoKey(corePayload.room);
    const sigBuffer = await crypto.subtle.sign("HMAC", hmacKey, new TextEncoder().encode(canonical));
    const bytes = new Uint8Array(sigBuffer);
    let hex = "";
    for (let i = 0; i < bytes.length; i++) {
        hex += bytes[i].toString(16).padStart(2, "0");
    }
    return hex;
}

async function createSignedPacket(room, type, data) {
    const peerIds = Array.from(getLocalPeerIds());
    const plainPayload = {
        senderName: getActiveUsername(),
        roomToken: room === state.currentRoom ? myRoomToken : "",
        ...(data || {}),
        peerId: peerIds[0] || null,
        peerIds
    };
    const enc = await encryptRoomPayload(room, plainPayload);
    const core = {
        packetId: `${CLIENT_ID}_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
        room,
        senderId: CLIENT_ID,
        type,
        ts: Date.now(),
        enc
    };
    const tag = await computePacketTag(core);
    return { ...core, tag };
}

function isPeerActiveInRoom(roomName, peerId) {
    if (!roomName || !peerId) return false;
    if (peerId === CLIENT_ID) {
        return !sections.room?.hidden && hasLoggedIn && state.currentRoom === roomName && Boolean(myRoomToken);
    }
    return Boolean(onlinePeersByRoom.get(roomName)?.has(peerId));
}

function getCurrentRoomHostId(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    if (!clean || isPublicRoom(clean)) {
        roomHostId = null;
        if (state.rooms[clean]) {
            state.rooms[clean].hostId = "";
        }
        return null;
    }
    if (roomHostId && isPeerActiveInRoom(clean, roomHostId)) {
        return roomHostId;
    }
    const candidates = [];
    if (!sections.room?.hidden && hasLoggedIn && state.currentRoom === clean && myRoomToken) {
        candidates.push(CLIENT_ID);
    }
    const roomPeers = onlinePeersByRoom.get(clean);
    if (roomPeers) {
        for (const peerId of roomPeers.keys()) {
            if (!candidates.includes(peerId)) {
                candidates.push(peerId);
            }
        }
    }
    candidates.sort();
    roomHostId = candidates[0] || null;
    if (state.rooms[clean]) {
        state.rooms[clean].hostId = roomHostId || "";
    }
    return roomHostId;
}

function clearHostTimers() {
    clearTimeout(hostFailoverTimer);
    clearInterval(sessionCloseTimer);
    hostFailoverTimer = null;
    sessionCloseTimer = null;
    sessionClosing = false;
}

function appendSystemMessage(roomName, text) {
    const clean = ensureRoom(roomName);
    const roomData = state.rooms[clean];
    roomData.messages.push({
        id: `sys_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
        author: "System",
        text,
        ts: Date.now(),
        sending: false,
        system: true
    });
    if (state.currentRoom === clean) {
        renderRoom();
    }
}

function startHostShutdownCountdown(roomName) {
    if (isPublicRoom(roomName) || sessionClosing || state.currentRoom !== roomName) return;
    sessionClosing = true;
    let remaining = 5;

    appendSystemMessage(roomName, `Host has left the room! Session closes in ${remaining} seconds!`);

    sessionCloseTimer = setInterval(() => {
        if (state.currentRoom !== roomName || isPublicRoom(roomName)) {
            clearHostTimers();
            return;
        }
        const nextHost = getCurrentRoomHostId(roomName);
        if (nextHost && nextHost !== CLIENT_ID && isPeerActiveInRoom(roomName, nextHost)) {
            clearHostTimers();
            roomHostId = nextHost;
            return;
        }
        remaining -= 1;
        if (remaining <= 0) {
            clearHostTimers();
            leaveCurrentRoom(true);
            return;
        }
        appendSystemMessage(roomName, `Host has left the room! Session closes in ${remaining} seconds!`);
    }, 1000);
}

function handleRoomHostDeparture(roomName, departedPeerId) {
    if (!roomName || isPublicRoom(roomName) || state.currentRoom !== roomName || departedPeerId !== roomHostId) return;
    roomHostId = null;

    const fallbackHost = getCurrentRoomHostId(roomName);
    if (fallbackHost) {
        roomHostId = fallbackHost;
        return;
    }

    clearTimeout(hostFailoverTimer);
    hostFailoverTimer = setTimeout(() => {
        if (state.currentRoom !== roomName || isPublicRoom(roomName)) return;
        const promoted = getCurrentRoomHostId(roomName);
        if (promoted) {
            roomHostId = promoted;
            return;
        }
        startHostShutdownCountdown(roomName);
    }, 600);
}

function removePeerFromRoom(roomName, senderId, remotePeerIds = []) {
    const clean = ensureRoom(roomName);
    onlinePeersByRoom.get(clean)?.delete(senderId);
    getAuthorizedMap(clean).delete(senderId);

    for (const remotePeerId of remotePeerIds) {
        if (!remotePeerId) continue;
        for (const [key, conn] of peerConnections.entries()) {
            if (conn?.peer === remotePeerId || key.endsWith(`:${remotePeerId}`)) {
                peerConnections.delete(key);
                try {
                    conn.close();
                } catch { }
            }
        }
    }

    rebuildRoomParticipants(clean);
    syncPublicCounts();
    renderTopbar();
    if (state.currentRoom === clean) {
        renderRoom();
    }
    handleRoomHostDeparture(clean, senderId);
}

function isSenderAuthorizedInRoom(roomName, senderId, token) {
    if (!roomName || !senderId) return false;
    if (isPublicRoom(roomName)) return true;
    if (getCurrentRoomHostId(roomName) === senderId) return true;
    const authMap = getAuthorizedMap(roomName);
    const expected = authMap.get(senderId);
    return Boolean(expected && token && expected === token);
}

async function handleHostJoinRequest(packet, decrypted) {
    const roomName = ensureRoom(packet.room);
    if (isPublicRoom(roomName)) return;
    const hostId = getCurrentRoomHostId(roomName);
    if (hostId !== CLIENT_ID) return;

    const roomData = state.rooms[roomName];
    const meta = knownRoomMeta.get(roomName) || roomData;
    const requiredPassword = meta.password || roomData.password || "";
    const maxUsers = Number(meta.maxUsers || roomData.maxUsers) || 0;
    const suppliedPassword = String(decrypted.password || "");

    const currentCount = getRoomActiveCount(roomName);
    const alreadyAuthorized = getAuthorizedMap(roomName).has(packet.senderId);

    if (requiredPassword && suppliedPassword !== requiredPassword) {
        await broadcastPacket("join_deny", {
            targetId: packet.senderId,
            reason: "bad_password"
        }, roomName);
        return;
    }

    if (!alreadyAuthorized && maxUsers > 0 && currentCount >= maxUsers) {
        await broadcastPacket("join_deny", {
            targetId: packet.senderId,
            reason: "room_full"
        }, roomName);
        return;
    }

    const token = issueSessionToken(roomName, packet.senderId);
    getAuthorizedMap(roomName).set(packet.senderId, token);
    recordPeerPresence(roomName, packet.senderId, decrypted.senderName, decrypted.vc, {
        hasPassword: Boolean(requiredPassword),
        maxUsers,
        creatorAnon: Boolean(meta.creatorAnon)
    });

    await broadcastPacket("join_grant", {
        targetId: packet.senderId,
        roomToken: token,
        hasPassword: Boolean(requiredPassword),
        maxUsers,
        creatorAnon: Boolean(meta.creatorAnon)
    }, roomName);

    rebuildRoomParticipants(roomName);
    syncPublicCounts();
    renderTopbar();
    if (state.currentRoom === roomName) {
        renderRoom();
    }
}

async function verifyAndConsumePacket(rawPacket, viaRelay) {
    if (!rawPacket || typeof rawPacket !== "object") return;
    if (!rawPacket.packetId || !rawPacket.tag || !rawPacket.room || !rawPacket.type || !rawPacket.enc) return;

    const cleanRoom = String(rawPacket.room || "").trim().slice(0, 20);
    if (!cleanRoom) return;

    const dedupeKey = `${rawPacket.packetId}:${rawPacket.tag}`;
    if (seenPackets.has(dedupeKey)) {
        lastPacketInfo = `First-wins dropped duplicate ${rawPacket.type} via ${viaRelay} [tag ${rawPacket.tag.slice(0, 8)}]`;
        return;
    }

    const expectedTag = await computePacketTag({ ...rawPacket, room: cleanRoom });
    if (expectedTag !== rawPacket.tag) {
        return;
    }

    const decrypted = await decryptRoomPayload(cleanRoom, rawPacket.enc);
    if (!decrypted || typeof decrypted !== "object") {
        return;
    }

    seenPackets.set(dedupeKey, Date.now());
    pruneSeenPackets();
    lastPacketInfo = `First-wins accepted ${rawPacket.type} via ${viaRelay} [tag ${rawPacket.tag.slice(0, 8)}]`;

    if (rawPacket.senderId === CLIENT_ID) {
        return;
    }

    if (rawPacket.type === "join_request") {
        await handleHostJoinRequest({ ...rawPacket, room: cleanRoom }, decrypted);
        return;
    }

    if (rawPacket.type === "join_grant") {
        if (decrypted.targetId === CLIENT_ID && pendingRoomName === cleanRoom) {
            myRoomToken = String(decrypted.roomToken || "");
            knownRoomMeta.set(cleanRoom, {
                hasPassword: Boolean(decrypted.hasPassword),
                maxUsers: Number(decrypted.maxUsers) || 0,
                creatorAnon: Boolean(decrypted.creatorAnon),
                updatedAt: Date.now()
            });
            if (pendingJoinResolver) {
                const res = pendingJoinResolver;
                pendingJoinResolver = null;
                res(Boolean(myRoomToken));
            }
        }
        return;
    }

    if (rawPacket.type === "join_deny") {
        if (decrypted.targetId === CLIENT_ID && pendingRoomName === cleanRoom) {
            myRoomToken = "";
            if (pendingJoinResolver) {
                const res = pendingJoinResolver;
                pendingJoinResolver = null;
                res(false);
            }
        }
        return;
    }

    if (rawPacket.type !== "leave" && !isPublicRoom(cleanRoom)) {
        if (!isSenderAuthorizedInRoom(cleanRoom, rawPacket.senderId, decrypted.roomToken)) {
            return;
        }
    }

    const remotePeerIds = [];
    if (Array.isArray(decrypted.peerIds)) {
        decrypted.peerIds.forEach(id => {
            if (typeof id === "string" && id && !remotePeerIds.includes(id)) {
                remotePeerIds.push(id);
            }
        });
    }
    if (typeof decrypted.peerId === "string" && decrypted.peerId && !remotePeerIds.includes(decrypted.peerId)) {
        remotePeerIds.push(decrypted.peerId);
    }

    if (rawPacket.type !== "leave") {
        for (const remoteId of remotePeerIds) {
            if (!isLocalPeerId(remoteId)) {
                knownPeerIds.add(remoteId);
                connectToKnownPeer(remoteId);
                if (inCall && micStream && decrypted.vc?.inCall) {
                    callRoomPeer(remoteId);
                }
            }
        }
    }

    applyIncomingPacket({
        ...rawPacket,
        room: cleanRoom,
        senderName: decrypted.senderName || "Anonymous",
        data: {
            ...decrypted,
            remotePeerIds
        }
    });
}

function recordPeerPresence(roomName, senderId, senderName, vcState, roomMeta) {
    if (!onlinePeersByRoom.has(roomName)) {
        onlinePeersByRoom.set(roomName, new Map());
    }
    const roomPeers = onlinePeersByRoom.get(roomName);
    const prev = roomPeers.get(senderId);
    const cleanName = (senderName || prev?.name || "Anonymous").slice(0, 20);
    const voiceMutedLocally = isVoiceForceMuted(senderId, cleanName);
    roomPeers.set(senderId, {
        name: cleanName,
        lastSeen: Date.now(),
        inCall: vcState ? Boolean(vcState.inCall) : Boolean(prev?.inCall),
        muted: vcState ? Boolean(vcState.muted) : Boolean(prev?.muted),
        forceMuted: voiceMutedLocally || (vcState ? Boolean(vcState.forceMuted) : Boolean(prev?.forceMuted)),
        speaking: voiceMutedLocally ? false : (vcState ? Boolean(vcState.speaking && !vcState.muted && !vcState.forceMuted) : false)
    });
    if (roomMeta && typeof roomMeta === "object") {
        const existingMeta = knownRoomMeta.get(roomName);
        knownRoomMeta.set(roomName, {
            hasPassword: typeof roomMeta.hasPassword === "boolean" ? roomMeta.hasPassword : Boolean(existingMeta?.hasPassword || state.rooms[roomName]?.password),
            maxUsers: Number.isFinite(Number(roomMeta.maxUsers)) && Number(roomMeta.maxUsers) > 0 ? Math.floor(Number(roomMeta.maxUsers)) : (existingMeta?.maxUsers || 0),
            creatorAnon: typeof roomMeta.creatorAnon === "boolean" ? roomMeta.creatorAnon : (existingMeta?.creatorAnon ?? (cleanName === "Anonymous")),
            updatedAt: Date.now()
        });
    }
}

function pruneStalePeers() {
    const now = Date.now();
    const departedHosts = [];
    let changed = false;

    for (const [roomName, roomPeers] of onlinePeersByRoom.entries()) {
        for (const [peerId, info] of roomPeers.entries()) {
            if (now - info.lastSeen > 18000) {
                roomPeers.delete(peerId);
                getAuthorizedMap(roomName).delete(peerId);
                if (!isPublicRoom(roomName) && state.currentRoom === roomName && peerId === roomHostId) {
                    departedHosts.push({ roomName, peerId });
                }
                changed = true;
            }
        }
        rebuildRoomParticipants(roomName);
    }

    if (changed) {
        syncPublicCounts();
        renderTopbar();
        renderRoom();
    }

    departedHosts.forEach(({ roomName, peerId }) => {
        handleRoomHostDeparture(roomName, peerId);
    });
}

function rebuildRoomParticipants(roomName) {
    if (!roomName) return;
    const clean = ensureRoom(roomName);
    const roomData = state.rooms[clean];
    const me = getActiveUsername();
    const activeHostId = isPublicRoom(clean) ? null : getCurrentRoomHostId(clean);
    const userEntries = [];
    const vcList = [];

    if (!sections.room?.hidden && hasLoggedIn && state.currentRoom === clean) {
        userEntries.push({
            id: CLIENT_ID,
            isLocal: true,
            name: me,
            isHost: Boolean(activeHostId && activeHostId === CLIENT_ID),
            messageBlocked: false
        });
        if (inCall) {
            const localVc = getLocalVcPayload();
            vcList.push({
                id: CLIENT_ID,
                isLocal: true,
                name: me,
                speaking: localVc.speaking,
                muted: localVc.muted,
                forceMuted: false
            });
        }
    }

    const roomPeers = onlinePeersByRoom.get(clean);
    if (roomPeers) {
        for (const [peerId, info] of roomPeers.entries()) {
            if (peerId === CLIENT_ID) continue;
            const msgBlocked = isMessageBlocked(peerId, info.name);
            const voiceMutedLocally = isVoiceForceMuted(peerId, info.name);
            userEntries.push({
                id: peerId,
                isLocal: false,
                name: info.name,
                isHost: Boolean(activeHostId && activeHostId === peerId),
                messageBlocked: msgBlocked
            });
            if (info.inCall) {
                vcList.push({
                    id: peerId,
                    isLocal: false,
                    name: info.name,
                    speaking: voiceMutedLocally ? false : Boolean(info.speaking && !info.muted && !info.forceMuted),
                    muted: Boolean(info.muted),
                    forceMuted: voiceMutedLocally || Boolean(info.forceMuted)
                });
            }
        }
    }

    roomData.users = userEntries;
    roomData.vcUsers = vcList;
}

function applyIncomingPacket(packet) {
    const roomName = ensureRoom(packet.room);
    const roomData = state.rooms[roomName];

    if (packet.type === "leave") {
        removePeerFromRoom(roomName, packet.senderId, packet.data?.remotePeerIds || (packet.data?.peerId ? [packet.data.peerId] : []));
        return;
    }

    recordPeerPresence(roomName, packet.senderId, packet.senderName, packet.data?.vc, packet.data?.roomMeta);

    if (state.currentRoom === roomName && !isPublicRoom(roomName)) {
        if (!roomHostId) {
            roomHostId = getCurrentRoomHostId(roomName);
        }
        if (sessionClosing && roomHostId === packet.senderId) {
            clearHostTimers();
        }
    }

    if (packet.type === "chat") {
        const msgId = packet.packetId;
        const alreadyStored = roomData.messages.some(m => m.id === msgId);
        const imgSrc = sanitizeImageSrc(packet.data?.image);
        const textVal = String(packet.data?.text || "").slice(0, 400);
        if (!alreadyStored && (textVal.trim() || imgSrc)) {
            roomData.messages.push({
                id: msgId,
                senderId: packet.senderId,
                author: (packet.senderName || "Anonymous").slice(0, 20),
                text: textVal,
                image: imgSrc,
                ts: packet.ts || Date.now(),
                sending: false
            });
        }
    } else if (packet.type === "sync_request") {
        if (!sections.room?.hidden && state.currentRoom === roomName && (isPublicRoom(roomName) || myRoomToken || getCurrentRoomHostId(roomName) === CLIENT_ID)) {
            const existingPeer = onlinePeersByRoom.get(roomName)?.get(packet.senderId);
            const recentlySeen = existingPeer && (Date.now() - existingPeer.lastSeen < 4000);
            if (!recentlySeen) {
                broadcastPacket("presence", {
                    vc: getLocalVcPayload(),
                    roomMeta: getRoomMetaPayload(roomName)
                }, roomName);
            }
            const recent = roomData.messages.filter(m => !m.sending && !m.system).slice(-25);
            if (recent.length > 0) {
                broadcastPacket("history_sync", { messages: recent }, roomName);
            }
        }
    } else if (packet.type === "history_sync") {
        const incoming = Array.isArray(packet.data?.messages) ? packet.data.messages : [];
        let added = false;
        incoming.forEach(m => {
            if (!m?.id) return;
            const imgSrc = sanitizeImageSrc(m.image);
            const textVal = String(m.text || "").slice(0, 400);
            if (!textVal.trim() && !imgSrc) return;
            if (!roomData.messages.some(existing => existing.id === m.id)) {
                roomData.messages.push({
                    id: m.id,
                    senderId: m.senderId || "",
                    author: String(m.author || "Anonymous").slice(0, 20),
                    text: textVal,
                    image: imgSrc,
                    ts: m.ts || Date.now(),
                    sending: false
                });
                added = true;
            }
        });
        if (added) {
            roomData.messages.sort((a, b) => (a.ts || 0) - (b.ts || 0));
        }
    }

    rebuildRoomParticipants(roomName);
    syncPublicCounts();
    renderTopbar();
    if (state.currentRoom === roomName) {
        renderRoom();
    }
}

function getRoomMetaPayload(roomName) {
    const clean = ensureRoom(roomName);
    const r = state.rooms[clean];
    const remoteMeta = knownRoomMeta.get(clean);
    return {
        hasPassword: Boolean(r.password || remoteMeta?.hasPassword),
        maxUsers: r.maxUsers || remoteMeta?.maxUsers || 0,
        creatorAnon: typeof r.creatorAnon === "boolean" ? r.creatorAnon : Boolean(remoteMeta?.creatorAnon)
    };
}

async function dispatchSignedPacket(packet, targetRoom) {
    const cleanTarget = (targetRoom || "").trim().slice(0, 20);
    if (!cleanTarget || cleanTarget !== packet.room) return;
    if (cleanTarget !== state.currentRoom && packet.type !== "leave") return;

    const serialized = JSON.stringify(packet);
    const slug = roomSlug(cleanTarget);
    const deliveries = [];

    for (const conn of peerConnections.values()) {
        if (conn && conn.open) {
            deliveries.push(
                Promise.resolve().then(() => {
                    conn.send(packet);
                }).catch(() => { })
            );
        }
    }

    for (const [id, client] of mqttClients.entries()) {
        if (client && client.connected) {
            deliveries.push(
                new Promise(resolve => {
                    try {
                        client.publish(`chatsysv2/rooms/${slug}`, serialized, { qos: 0 }, () => {
                            transportStatus[id] = "online";
                            resolve();
                        });
                    } catch {
                        resolve();
                    }
                })
            );
        }
    }

    if (Date.now() >= ntfyBackoffUntil) {
        for (const srv of NTFY_SERVERS) {
            deliveries.push(
                fetch(`${srv.base}/chatsysv2_${slug}`, {
                    method: "POST",
                    body: serialized
                }).then(res => {
                    if (res.status === 429) {
                        ntfyBackoffUntil = Date.now() + 30000;
                        transportStatus[srv.id] = "rate_limited";
                        return;
                    }
                    if (res.ok) transportStatus[srv.id] = "online";
                }).catch(() => {
                    transportStatus[srv.id] = "degraded";
                })
            );
        }
    }

    if (deliveries.length > 0) {
        await Promise.allSettled(deliveries);
    }
}

async function broadcastPacket(type, data, targetRoom = state.currentRoom) {
    const cleanTarget = (targetRoom || "").trim().slice(0, 20);
    if (!cleanTarget) return null;
    if (type === "chat" && !isPublicRoom(cleanTarget) && !myRoomToken && getCurrentRoomHostId(cleanTarget) !== CLIENT_ID) {
        return null;
    }
    const packet = await createSignedPacket(cleanTarget, type, data);
    seenPackets.set(`${packet.packetId}:${packet.tag}`, Date.now());
    await dispatchSignedPacket(packet, cleanTarget);
    return packet;
}

function setupMqttTransports() {
    if (typeof mqtt === "undefined") return;
    MQTT_BROKERS.forEach(broker => {
        try {
            const client = mqtt.connect(broker.url, {
                clientId: `${CLIENT_ID}_${broker.id}`,
                clean: true,
                reconnectPeriod: 4000,
                connectTimeout: 8000
            });

            client.on("connect", () => {
                transportStatus[broker.id] = "online";
                if (state.currentRoom) {
                    client.subscribe(`chatsysv2/rooms/${roomSlug(state.currentRoom)}`);
                }
                refreshOverlayInfo();
            });

            client.on("reconnect", () => {
                transportStatus[broker.id] = "reconnecting";
            });

            client.on("error", () => {
                transportStatus[broker.id] = "error";
            });

            client.on("message", (topic, payload) => {
                if (!state.currentRoom || topic !== `chatsysv2/rooms/${roomSlug(state.currentRoom)}`) return;
                try {
                    const parsed = JSON.parse(payload.toString());
                    verifyAndConsumePacket(parsed, broker.id);
                } catch { }
            });

            mqttClients.set(broker.id, client);
        } catch {
            transportStatus[broker.id] = "error";
        }
    });
}

function closeNtfyStreams() {
    while (ntfyStreams.length > 0) {
        const es = ntfyStreams.pop();
        try {
            es.close();
        } catch { }
    }
}

function setupNtfyStreams(roomName) {
    closeNtfyStreams();
    if (!roomName) return;

    const slug = roomSlug(roomName);
    NTFY_SERVERS.forEach(srv => {
        try {
            const es = new EventSource(`${srv.base}/chatsysv2_${slug}/sse`);
            es.onopen = () => {
                transportStatus[srv.id] = "online";
                refreshOverlayInfo();
            };
            es.onmessage = event => {
                try {
                    const envelope = JSON.parse(event.data);
                    if (envelope?.message) {
                        const packet = JSON.parse(envelope.message);
                        verifyAndConsumePacket(packet, srv.id);
                    }
                } catch { }
            };
            es.onerror = () => {
                transportStatus[srv.id] = "reconnecting";
            };
            ntfyStreams.push(es);
        } catch {
            transportStatus[srv.id] = "error";
        }
    });
}

function bindPeerConnection(conn, serverId) {
    if (!conn || !conn.peer || isLocalPeerId(conn.peer)) return;
    const key = `${serverId}:${conn.peer}`;
    const existing = peerConnections.get(key);
    if (existing && existing !== conn) {
        try {
            existing.close();
        } catch { }
    }
    peerConnections.set(key, conn);

    conn.on("open", () => {
        transportStatus[serverId] = "online";
        if (state.currentRoom) {
            broadcastPacket("presence", {
                vc: getLocalVcPayload(),
                roomMeta: getRoomMetaPayload(state.currentRoom)
            }, state.currentRoom);
        }
        refreshOverlayInfo();
    });

    conn.on("data", data => {
        verifyAndConsumePacket(data, `p2p:${serverId}`);
    });

    conn.on("close", () => {
        if (peerConnections.get(key) === conn) {
            peerConnections.delete(key);
        }
    });

    conn.on("error", () => {
        if (peerConnections.get(key) === conn) {
            peerConnections.delete(key);
        }
    });
}

function connectToKnownPeer(remotePeerId) {
    if (!remotePeerId || isLocalPeerId(remotePeerId)) return;

    for (const [serverId, entry] of p2pInstances.entries()) {
        const peer = entry?.peer;
        if (!peer || peer.destroyed || !peer.open) continue;
        const key = `${serverId}:${remotePeerId}`;
        if (peerConnections.has(key)) continue;
        try {
            const conn = peer.connect(remotePeerId, { reliable: true });
            bindPeerConnection(conn, serverId);
        } catch { }
    }
}

function destroyPeerInstances() {
    for (const conn of peerConnections.values()) {
        try {
            conn.close();
        } catch { }
    }
    peerConnections.clear();

    for (const [serverId, entry] of p2pInstances.entries()) {
        try {
            entry?.peer?.destroy();
        } catch { }
        transportStatus[serverId] = "offline";
    }
    p2pInstances.clear();
}

function createPeerForServer(serverCfg, desiredId) {
    if (typeof Peer === "undefined" || !serverCfg) return;
    const existingEntry = p2pInstances.get(serverCfg.id);
    if (existingEntry?.peer) {
        try {
            existingEntry.peer.destroy();
        } catch { }
    }

    transportStatus[serverCfg.id] = "connecting";

    const opts = {
        host: serverCfg.host,
        port: serverCfg.port,
        path: serverCfg.path,
        key: serverCfg.key,
        secure: serverCfg.secure
    };

    let peer;
    try {
        peer = desiredId ? new Peer(desiredId, opts) : new Peer(opts);
    } catch {
        transportStatus[serverCfg.id] = "error";
        return;
    }

    p2pInstances.set(serverCfg.id, { config: serverCfg, peer, id: desiredId || null });

    peer.on("open", id => {
        transportStatus[serverCfg.id] = "online";
        p2pInstances.set(serverCfg.id, { config: serverCfg, peer, id });
        for (const remoteId of knownPeerIds) {
            connectToKnownPeer(remoteId);
        }
        if (state.currentRoom) {
            broadcastPacket("presence", {
                vc: getLocalVcPayload(),
                roomMeta: getRoomMetaPayload(state.currentRoom)
            }, state.currentRoom);
        }
        refreshOverlayInfo();
    });

    peer.on("connection", conn => {
        bindPeerConnection(conn, serverCfg.id);
    });

    peer.on("call", call => {
        if (!inCall || !state.currentRoom || isLocalPeerId(call?.peer)) {
            try {
                call?.close();
            } catch { }
            return;
        }
        if (!micStream) {
            pendingIncomingCalls.push(call);
            return;
        }
        attachVoiceCallHandlers(call);
        try {
            call.answer(micStream);
        } catch { }
    });

    peer.on("error", err => {
        if (desiredId && err?.type === "unavailable-id") {
            createPeerForServer(serverCfg, null);
            return;
        }
        transportStatus[serverCfg.id] = "fallback";
        refreshOverlayInfo();
    });

    peer.on("disconnected", () => {
        if (transportStatus[serverCfg.id] === "online") {
            transportStatus[serverCfg.id] = "reconnecting";
        }
    });
}

function setupPeerMesh(roomName) {
    if (!roomName) return;
    destroyPeerInstances();
    const slug = roomSlug(roomName);
    P2P_SERVERS.forEach(serverCfg => {
        const peerId = `${CLIENT_ID}_${slug}_${serverCfg.id}`;
        createPeerForServer(serverCfg, peerId);
    });
}

function joinRoomTransports(roomName) {
    const slug = roomSlug(roomName);
    for (const client of mqttClients.values()) {
        if (client && client.connected) {
            client.subscribe(`chatsysv2/rooms/${slug}`);
        }
    }
    setupNtfyStreams(roomName);
    setupPeerMesh(roomName);
    broadcastPacket("sync_request", {
        vc: getLocalVcPayload(),
        roomMeta: getRoomMetaPayload(roomName)
    }, roomName);
}

function leaveCurrentRoom(skipBroadcast = false) {
    const roomName = state.currentRoom;
    clearHostTimers();
    roomHostId = null;
    myRoomToken = "";
    pendingImageDataUrl = "";
    renderPendingImagePreview();

    if (roomName) {
        const slug = roomSlug(roomName);
        if (!skipBroadcast) {
            broadcastPacket("leave", {
                vc: { inCall: false, muted: false, forceMuted: false, speaking: false }
            }, roomName);
        }

        for (const client of mqttClients.values()) {
            if (client && client.connected) {
                try {
                    client.unsubscribe(`chatsysv2/rooms/${slug}`);
                } catch { }
            }
        }
    }

    stopMicCapture();
    inCall = false;
    muted = false;
    forceMuted = false;
    speaking = false;
    state.currentRoom = "";

    closeNtfyStreams();
    destroyPeerInstances();

    if (roomName) {
        rebuildRoomParticipants(roomName);
    }
    syncPublicCounts();
    renderTopbar();
    renderRoom();
    showSection("idEntry");
}

function ensureRoom(roomName) {
    const clean = (roomName || "Public 1").trim().slice(0, 20) || "Public 1";
    if (!state.rooms[clean]) {
        state.rooms[clean] = {
            users: [],
            vcUsers: [],
            messages: [],
            password: "",
            maxUsers: 0,
            creatorAnon: false,
            hostId: ""
        };
    }
    return clean;
}

function isRoomOccupiedRemotely(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    if (!clean) return false;
    const roomPeers = onlinePeersByRoom.get(clean);
    if (!roomPeers) return false;
    for (const peerId of roomPeers.keys()) {
        if (peerId !== CLIENT_ID) return true;
    }
    return false;
}

function isKnownRoom(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    if (!clean) return false;
    if (isPublicRoom(clean)) return true;
    return Boolean(
        knownRoomMeta.has(clean) ||
        isRoomOccupiedRemotely(clean) ||
        (state.rooms[clean]?.messages?.length ?? 0) > 0
    );
}

function getRoomActiveCount(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    if (!clean) return 0;
    let count = 0;
    if (!sections.room?.hidden && hasLoggedIn && state.currentRoom === clean) {
        count += 1;
    }
    const roomPeers = onlinePeersByRoom.get(clean);
    if (roomPeers) {
        for (const peerId of roomPeers.keys()) {
            if (peerId !== CLIENT_ID) {
                count += 1;
            }
        }
    }
    return count;
}

function openRoomWarningsIfNeeded(roomName, onProceed) {
    const clean = ensureRoom(roomName);
    const meta = knownRoomMeta.get(clean) || state.rooms[clean] || {};
    const isAnon = Boolean(meta.creatorAnon);
    const isPasswordless = !Boolean(meta.hasPassword || meta.password);
    const hasManyUsers = getRoomActiveCount(clean) > 20;

    if (!roomWarningsPopup || (!isAnon && !isPasswordless && !hasManyUsers)) {
        onProceed();
        return;
    }

    if (isRoomMadeByAnonEl) isRoomMadeByAnonEl.hidden = !isAnon;
    if (isRoomPasswordlessEl) isRoomPasswordlessEl.hidden = !isPasswordless;
    if (roomHasManyUsersEl) roomHasManyUsersEl.hidden = !hasManyUsers;

    pendingRoomName = clean;
    openOverlay(roomWarningsPopup);
}

function submitHostJoinHandshake(roomName, suppliedPassword = "") {
    const clean = ensureRoom(roomName);
    if (isPublicRoom(clean)) {
        myRoomToken = issueSessionToken(clean, CLIENT_ID);
        return Promise.resolve(true);
    }

    return new Promise(resolve => {
        pendingRoomName = clean;
        pendingJoinResolver = resolve;

        const slug = roomSlug(clean);
        const tempCleanups = [];
        let settled = false;

        const finish = allowed => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            tempCleanups.forEach(fn => {
                try {
                    fn();
                } catch { }
            });
            if (pendingJoinResolver === resolve) {
                pendingJoinResolver = null;
            }
            resolve(Boolean(allowed));
        };

        const timer = setTimeout(() => {
            if (!isRoomOccupiedRemotely(clean)) {
                myRoomToken = issueSessionToken(clean, CLIENT_ID);
                getAuthorizedMap(clean).set(CLIENT_ID, myRoomToken);
                finish(true);
                return;
            }
            finish(false);
        }, 1600);

        const wrappedResolve = allowed => {
            finish(allowed);
        };
        pendingJoinResolver = wrappedResolve;

        for (const [id, client] of mqttClients.entries()) {
            if (client && client.connected) {
                const topic = `chatsysv2/rooms/${slug}`;
                const onMsg = (t, payload) => {
                    if (t !== topic) return;
                    try {
                        const parsed = JSON.parse(payload.toString());
                        verifyAndConsumePacket(parsed, id);
                    } catch { }
                };
                try {
                    client.subscribe(topic);
                    client.on("message", onMsg);
                    tempCleanups.push(() => {
                        try {
                            client.off("message", onMsg);
                        } catch { }
                    });
                } catch { }
            }
        }

        const esList = [];
        for (const srv of NTFY_SERVERS) {
            try {
                const es = new EventSource(`${srv.base}/chatsysv2_${slug}/sse`);
                es.onmessage = event => {
                    try {
                        const envelope = JSON.parse(event.data);
                        if (envelope?.message) {
                            const packet = JSON.parse(envelope.message);
                            verifyAndConsumePacket(packet, srv.id);
                        }
                    } catch { }
                };
                esList.push(es);
            } catch { }
        }
        tempCleanups.push(() => {
            esList.forEach(es => {
                try {
                    es.close();
                } catch { }
            });
        });

        createSignedPacket(clean, "join_request", {
            password: suppliedPassword,
            vc: getLocalVcPayload()
        }).then(packet => {
            dispatchSignedPacket(packet, clean);
        }).catch(() => finish(false));
    });
}

async function requestJoinRoom(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    if (!clean) {
        startLoadingIntoRoom("Public 1");
        return;
    }

    if (isPublicRoom(clean)) {
        openRoomWarningsIfNeeded(clean, () => startLoadingIntoRoom(clean));
        return;
    }

    const meta = knownRoomMeta.get(clean) || state.rooms[clean] || {};
    const maxUsers = Number(meta.maxUsers) || 0;
    if (maxUsers > 0 && getRoomActiveCount(clean) >= maxUsers) {
        return;
    }

    if (meta.hasPassword || meta.password) {
        pendingRoomName = clean;
        if (roomPasswordInput) roomPasswordInput.value = "";
        openOverlay(roomPasswordPopup);
        return;
    }

    if (!isKnownRoom(clean)) {
        pendingRoomName = clean;
        if (createRoomPasswordInput) createRoomPasswordInput.value = "";
        if (createRoomMaxUsersInput) createRoomMaxUsersInput.value = "";
        openOverlay(createRoomPopup);
        return;
    }

    const granted = await submitHostJoinHandshake(clean, "");
    if (!granted) return;
    openRoomWarningsIfNeeded(clean, () => startLoadingIntoRoom(clean));
}

function syncPublicCounts() {
    PUBLIC_ROOMS.forEach(pub => {
        state.publicCounts[pub] = getRoomActiveCount(pub);
    });
    document.getElementById("userCountPublic1").textContent = state.publicCounts["Public 1"];
    document.getElementById("userCountPublic2").textContent = state.publicCounts["Public 2"];
    document.getElementById("userCountPublic3").textContent = state.publicCounts["Public 3"];
}

function renderTopbar() {
    const displayName = hasLoggedIn ? getActiveUsername() : "Guest";
    usernameDisplay.textContent = displayName;
    welcomeUsernameDisplay.textContent = `${getActiveUsername()}!`;

    const favs = state.favoriteRooms || [];
    const onlineFavs = favs.filter(roomName => getRoomActiveCount(roomName) > 0);

    if (favRoomsOnlineNotice) {
        favRoomsOnlineNotice.hidden = onlineFavs.length === 0;
    }

    favRoomsOnlineCount.textContent = onlineFavs.length;
    favRoomsOnlineS.textContent = onlineFavs.length === 1 ? "" : "s";

    favRoomsDropdown.innerHTML = "";
    if (onlineFavs.length === 0) {
        const emptyItem = document.createElement("p");
        emptyItem.className = "topbar-dropdown-entry";
        emptyItem.textContent = "No favorite rooms online";
        favRoomsDropdown.appendChild(emptyItem);
    } else {
        onlineFavs.forEach(roomName => {
            const link = document.createElement("a");
            link.className = "topbar-dropdown-entry";
            const count = getRoomActiveCount(roomName);
            link.textContent = `${roomName} (${count} User${count === 1 ? "" : "s"})`;
            link.addEventListener("click", () => requestJoinRoom(roomName));
            favRoomsDropdown.appendChild(link);
        });
    }
}

function renderRoom() {
    const roomName = state.currentRoom;
    if (!roomName) {
        roomIDDisplay.textContent = "";
        userListEl.innerHTML = "";
        vcUserListEl.innerHTML = "";
        messagesEl.innerHTML = "";
        if (toggleFavRoomBtn) toggleFavRoomBtn.textContent = "Favorite";
        updateInputMentionOverlay();
        updateCallButtonUI();
        return;
    }

    const clean = ensureRoom(roomName);
    state.currentRoom = clean;
    rebuildRoomParticipants(clean);
    const roomData = state.rooms[clean];
    const knownNames = getKnownUsernamesForRoom(clean);
    const me = getActiveUsername();

    roomIDDisplay.textContent = clean;

    if (toggleFavRoomBtn) {
        const isFav = (state.favoriteRooms || []).includes(clean);
        toggleFavRoomBtn.textContent = isFav ? "Unfavorite" : "Favorite";
    }

    userListEl.innerHTML = "";
    roomData.users.forEach(u => {
        const isObj = typeof u === "object" && u !== null;
        const userId = isObj ? u.id : null;
        const isLocal = Boolean(isObj && u.isLocal);
        const label = isObj ? u.name : String(u);
        const isHost = !isPublicRoom(clean) && Boolean(isObj && u.isHost);
        const msgBlocked = !isLocal && isMessageBlocked(userId, label);

        const span = document.createElement("span");
        span.className = "vc-user";
        if (isHost) {
            span.dataset.host = "true";
        }
        if (msgBlocked) {
            span.dataset.messageBlocked = "true";
        }
        span.textContent = label;
        if (!isLocal && (userId || label)) {
            span.addEventListener("click", () => toggleMessageBlockUser(userId, label));
        }
        userListEl.appendChild(span);
    });

    vcUserListEl.innerHTML = "";
    roomData.vcUsers.forEach(vu => {
        const voiceMuted = !vu.isLocal && isVoiceForceMuted(vu.id, vu.name);
        const span = document.createElement("span");
        span.className = "vc-user";
        span.dataset.speaking = String(voiceMuted ? false : Boolean(vu.speaking));
        span.dataset.muted = String(Boolean(vu.muted));
        span.dataset.forceMuted = String(voiceMuted || Boolean(vu.forceMuted));
        span.textContent = vu.name;
        if (!vu.isLocal) {
            span.addEventListener("click", () => toggleVoiceForceMuteUser(vu.id, vu.name));
        }
        vcUserListEl.appendChild(span);
    });

    messagesEl.innerHTML = "";
    roomData.messages.forEach(msg => {
        if (!msg.system && isMessageBlocked(msg.senderId, msg.author)) {
            const blockedHr = document.createElement("div");
            blockedHr.className = "hr";
            blockedHr.textContent = "Sent by blocked user";
            messagesEl.appendChild(blockedHr);
            return;
        }

        const wrapper = document.createElement("div");
        wrapper.className = "message";
        wrapper.dataset.sending = String(Boolean(msg.sending));

        if (!msg.system && hasLoggedIn && messageMentionsUsername(msg.text, me, knownNames)) {
            wrapper.classList.add("important");
        }

        const canvas = document.createElement("canvas");
        canvas.className = "message-img";

        const authorEl = document.createElement("p");
        authorEl.className = "message-name";
        authorEl.textContent = msg.author;

        const contentEl = document.createElement("p");
        contentEl.className = "message-content";
        contentEl.style.color = msg.sending ? "var(--hr)" : "";
        renderTextWithMentions(contentEl, msg.text, knownNames, false);

        wrapper.appendChild(canvas);
        wrapper.appendChild(authorEl);
        wrapper.appendChild(contentEl);

        const safeImg = sanitizeImageSrc(msg.image);
        if (safeImg) {
            const imgEl = document.createElement("img");
            imgEl.className = "message-content-img";
            imgEl.src = safeImg;
            imgEl.alt = "";
            wrapper.appendChild(imgEl);
        }

        messagesEl.appendChild(wrapper);
    });

    messagesEl.scrollTop = messagesEl.scrollHeight;
    updateInputMentionOverlay();
    updateCallButtonUI();
}

function updateCallButtonUI() {
    if (callControlBtn) {
        callControlBtn.dataset.inCall = String(inCall);
    }
    if (pickupIcon) pickupIcon.style.display = inCall ? "none" : "block";
    if (hangupIcon) hangupIcon.style.display = inCall ? "block" : "none";

    const isMuted = Boolean(muted || forceMuted);
    if (muteControlBtn) {
        muteControlBtn.dataset.muted = String(isMuted);
        muteControlBtn.dataset.forceMuted = String(Boolean(forceMuted));
    }
    if (unmuteIcon) unmuteIcon.style.display = isMuted ? "none" : "block";
    if (muteIcon) muteIcon.style.display = isMuted ? "block" : "none";
}

function refreshOverlayInfo() {
    const roomCount = Object.keys(state.rooms).length;
    const favCount = (state.favoriteRooms || []).length;
    if (dataSummaryText) {
        dataSummaryText.textContent = `User: ${getActiveUsername()} | Rooms: ${roomCount} | Favorites: ${favCount}`;
    }

    const activeCount = Object.values(transportStatus).filter(v => v === "online").length;
    const totalCount = Object.keys(transportStatus).length;
    if (transportStatusText) {
        transportStatusText.textContent = `Relays/P2P online: ${activeCount}/${totalCount} | ${lastPacketInfo}`;
    }

    if (toggleFavRoomBtn && state.currentRoom) {
        const isFav = (state.favoriteRooms || []).includes(state.currentRoom);
        toggleFavRoomBtn.textContent = isFav ? "Unfavorite" : "Favorite";
    }
}

function setUsernameAndProceed(newName, nextSection = "idEntry") {
    const cleaned = (newName || "Anonymous").trim().slice(0, 20) || "Anonymous";
    state.username = cleaned;
    hasLoggedIn = true;
    renderTopbar();
    renderRoom();
    showSection(nextSection);
    if (state.currentRoom) {
        broadcastPacket("presence", {
            vc: getLocalVcPayload(),
            roomMeta: getRoomMetaPayload(state.currentRoom)
        }, state.currentRoom);
    }
}

function startLoadingIntoRoom(roomName) {
    const target = ensureRoom(roomName);
    if (!myRoomToken) {
        myRoomToken = issueSessionToken(target, CLIENT_ID);
    }
    getAuthorizedMap(target).set(CLIENT_ID, myRoomToken);

    clearInterval(loadingTimer);
    clearHostTimers();
    showSection("loading");

    let step = 0;
    const total = 10;
    loadingStatus.textContent = `Loading the gloob floober... (${step}/${total})`;

    loadingTimer = setInterval(() => {
        step += 1;
        loadingStatus.textContent = `Loading the gloob floober... (${Math.min(step, total)}/${total})`;
        if (step >= total) {
            clearInterval(loadingTimer);
            state.currentRoom = target;
            roomHostId = isPublicRoom(target) ? null : (getCurrentRoomHostId(target) || CLIENT_ID);
            showSection("room");
            joinRoomTransports(target);
            syncPublicCounts();
            renderTopbar();
            renderRoom();
            broadcastPacket("presence", {
                vc: getLocalVcPayload(),
                roomMeta: getRoomMetaPayload(target)
            }, target);
        }
    }, 60);
}

async function sendCurrentMessage() {
    if (sessionClosing) return;
    const rawText = msgInputEl.value;
    const trimmed = rawText.trim();
    const imgSrc = sanitizeImageSrc(pendingImageDataUrl);
    if ((!trimmed && !imgSrc) || !state.currentRoom) return;

    const roomName = ensureRoom(state.currentRoom);
    if (!isPublicRoom(roomName) && !myRoomToken && getCurrentRoomHostId(roomName) !== CLIENT_ID) return;
    if (!isPublicRoom(roomName) && !getCurrentRoomHostId(roomName)) return;

    const roomData = state.rooms[roomName];
    const cleanText = rawText.slice(0, 400);
    const tempId = `${CLIENT_ID}_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;

    const messageEntry = {
        id: tempId,
        senderId: CLIENT_ID,
        author: getActiveUsername(),
        text: cleanText,
        image: imgSrc,
        ts: Date.now(),
        sending: true
    };

    roomData.messages.push(messageEntry);
    msgInputEl.value = "";
    pendingImageDataUrl = "";
    renderPendingImagePreview();
    updateInputMentionOverlay();
    renderRoom();

    const packet = await createSignedPacket(roomName, "chat", {
        text: cleanText,
        image: imgSrc,
        vc: getLocalVcPayload()
    });
    packet.packetId = tempId;
    packet.tag = await computePacketTag(packet);

    seenPackets.set(`${packet.packetId}:${packet.tag}`, Date.now());
    lastPacketInfo = `Encrypting & sending chat [tag ${packet.tag.slice(0, 8)}]`;

    await dispatchSignedPacket(packet, roomName);

    messageEntry.sending = false;
    messageEntry.ts = packet.ts;
    lastPacketInfo = `Sent encrypted chat [tag ${packet.tag.slice(0, 8)}]`;
    renderRoom();
}

imgAttachBtn?.addEventListener("click", () => {
    imageFileInput.value = "";
    imageFileInput.click();
});

imageFileInput.addEventListener("change", async () => {
    const file = imageFileInput.files?.[0];
    if (!file) return;
    try {
        const dataUrl = await fileToDataUrl(file);
        if (dataUrl) {
            pendingImageDataUrl = dataUrl;
            renderPendingImagePreview();
            msgInputEl?.focus();
        }
    } catch { }
});

enterRoomPasswordBtn?.addEventListener("click", async () => {
    const target = pendingRoomName;
    if (!target) {
        closeOverlays();
        return;
    }
    const entered = (roomPasswordInput?.value || "").trim();
    if (roomPasswordInput) roomPasswordInput.value = "";

    const granted = await submitHostJoinHandshake(target, entered);
    if (!granted) {
        return;
    }
    closeOverlays();
    openRoomWarningsIfNeeded(target, () => startLoadingIntoRoom(target));
});

roomPasswordInput?.addEventListener("keydown", e => {
    if (e.key === "Enter") {
        enterRoomPasswordBtn?.click();
    }
});

async function handleCreateRoomSubmit() {
    const target = pendingRoomName;
    if (!target) {
        closeOverlays();
        return;
    }

    const clean = ensureRoom(target);
    const pw = (createRoomPasswordInput?.value || "").trim().slice(0, 20);
    const rawMax = parseInt((createRoomMaxUsersInput?.value || "").trim(), 10);
    const maxUsers = Number.isFinite(rawMax) && rawMax > 0 ? Math.min(rawMax, 500) : 0;
    const creatorAnon = getActiveUsername() === "Anonymous";
    const assignedHost = isPublicRoom(clean) ? "" : CLIENT_ID;

    state.rooms[clean] = {
        users: [],
        vcUsers: [],
        messages: [],
        password: pw,
        maxUsers,
        creatorAnon,
        hostId: assignedHost
    };
    knownRoomMeta.set(clean, {
        hasPassword: Boolean(pw),
        maxUsers,
        creatorAnon,
        updatedAt: Date.now()
    });
    myRoomToken = issueSessionToken(clean, CLIENT_ID);
    getAuthorizedMap(clean).set(CLIENT_ID, myRoomToken);

    closeOverlays();
    startLoadingIntoRoom(clean);
}

createRoomBtn?.addEventListener("click", handleCreateRoomSubmit);

confirmRoomWarningBtn?.addEventListener("click", () => {
    const target = pendingRoomName;
    closeOverlays();
    if (target) {
        startLoadingIntoRoom(target);
    }
});

createRoomPasswordInput?.addEventListener("keydown", e => {
    if (e.key === "Enter") {
        handleCreateRoomSubmit();
    }
});

createRoomMaxUsersInput?.addEventListener("keydown", e => {
    if (e.key === "Enter") {
        handleCreateRoomSubmit();
    }
});

loginSubmitBtn?.addEventListener("click", () => {
    setUsernameAndProceed(loginUsernameInput.value, "idEntry");
});

loginUsernameInput?.addEventListener("keydown", e => {
    if (e.key === "Enter") {
        setUsernameAndProceed(loginUsernameInput.value, "idEntry");
    }
});

anonLoginBtn?.addEventListener("click", () => {
    setUsernameAndProceed("Anonymous", "idEntry");
});

joinCreateRoomBtn?.addEventListener("click", () => {
    const target = roomIdInput.value.trim() || "Public 1";
    requestJoinRoom(target);
});

roomIdInput?.addEventListener("keydown", e => {
    if (e.key === "Enter") {
        const target = roomIdInput.value.trim() || "Public 1";
        requestJoinRoom(target);
    }
});

joinPublic1Btn?.addEventListener("click", () => requestJoinRoom("Public 1"));
joinPublic2Btn?.addEventListener("click", () => requestJoinRoom("Public 2"));
joinPublic3Btn?.addEventListener("click", () => requestJoinRoom("Public 3"));

cancelLoadingBtn?.addEventListener("click", () => {
    clearInterval(loadingTimer);
    showSection("idEntry");
});

msgSendBtn?.addEventListener("click", sendCurrentMessage);

msgInputEl?.addEventListener("keydown", e => {
    if (e.key === "Enter" && !e.shiftKey) {
        e.preventDefault();
        sendCurrentMessage();
    }
});

callControlBtn?.addEventListener("click", async () => {
    if (!state.currentRoom) return;
    inCall = !inCall;
    if (inCall) {
        muted = false;
        forceMuted = false;
        speaking = false;
        renderRoom();
        await startMicCapture();
    } else {
        stopMicCapture();
        muted = false;
        forceMuted = false;
        speaking = false;
        renderRoom();
    }
    broadcastPacket("presence", {
        vc: getLocalVcPayload(),
        roomMeta: getRoomMetaPayload(state.currentRoom)
    }, state.currentRoom);
});

muteControlBtn?.addEventListener("click", () => {
    if (!state.currentRoom) return;
    if (forceMuted) {
        forceMuted = false;
        muted = false;
    } else {
        muted = !muted;
    }
    if (muted || forceMuted) {
        speaking = false;
    }
    applyMicTrackMuteState();
    renderRoom();
    broadcastPacket("presence", {
        vc: getLocalVcPayload(),
        roomMeta: getRoomMetaPayload(state.currentRoom)
    }, state.currentRoom);
});

manageDataBtn?.addEventListener("click", () => openOverlay(dataManagementPopup));
settingsBtn?.addEventListener("click", () => openOverlay(settingsPopup));

switchRoomBtn?.addEventListener("click", () => {
    closeOverlays();
    leaveCurrentRoom();
});

leaveCurrentRoomBtn?.addEventListener("click", () => {
    closeOverlays();
    leaveCurrentRoom();
});

changeNameBtn?.addEventListener("click", () => {
    closeOverlays();
    loginUsernameInput.value = hasLoggedIn ? state.username : "";
    showSection("login");
});

document.querySelectorAll(".popup-cls").forEach(btn => {
    btn.addEventListener("click", closeOverlays);
});

overlaysSection?.addEventListener("click", e => {
    if (e.target === overlaysSection) {
        closeOverlays();
    }
});

clearDataBtn?.addEventListener("click", () => {
    stopMicCapture();
    clearHostTimers();
    blockedMessageUsers.clear();
    forceMutedVoiceUsers.clear();
    authorizedRoomMembers.clear();
    myRoomToken = "";
    pendingImageDataUrl = "";
    renderPendingImagePreview();
    roomHostId = null;
    inCall = false;
    muted = false;
    forceMuted = false;
    speaking = false;
    hasLoggedIn = false;
    try {
        localStorage.removeItem(STORAGE_KEY);
    } catch { }
    state = loadState();
    syncPublicCounts();
    renderTopbar();
    renderRoom();
    refreshOverlayInfo();
    showSection("login");
});

toggleFavRoomBtn?.addEventListener("click", () => {
    const room = state.currentRoom;
    if (!room) return;
    const idx = state.favoriteRooms.indexOf(room);
    if (idx >= 0) {
        state.favoriteRooms.splice(idx, 1);
    } else {
        state.favoriteRooms.push(room);
    }
    saveState();
    renderTopbar();
    renderRoom();
    refreshOverlayInfo();
});

clearChatBtn?.addEventListener("click", () => {
    if (!state.currentRoom) return;
    const room = state.rooms[ensureRoom(state.currentRoom)];
    room.messages = [];
    renderRoom();
});

window.addEventListener("beforeunload", () => {
    stopMicCapture();
    if (state.currentRoom) {
        broadcastPacket("leave", {}, state.currentRoom);
    }
});

setupInputMentionOverlay();
setupMqttTransports();

heartbeatInterval = setInterval(() => {
    pruneStalePeers();
    if (hasLoggedIn && state.currentRoom) {
        broadcastPacket("presence", {
            vc: getLocalVcPayload(),
            roomMeta: getRoomMetaPayload(state.currentRoom)
        }, state.currentRoom);
    }
}, 5000);

syncPublicCounts();
renderTopbar();
renderRoom();
showSection(hasLoggedIn ? "idEntry" : "login");