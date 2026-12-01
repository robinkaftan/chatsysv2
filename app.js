const STORAGE_KEY = "chatsysv2_state_v5";
const CLIENT_ID = `peer_${Math.random().toString(36).slice(2, 10)}_${Date.now().toString(36)}`;
const SPEAKING_THRESHOLD = 0.025;
const PUBLIC_ROOMS = ["Public 1", "Public 2", "Public 3"];
const MAX_ATTACHED_IMAGES = 1;
const MAX_IMAGE_DIMENSION = 360;
const MAX_IMAGE_CHARS = 48000;
const IMAGE_CHUNK_SIZE = 3600;
const IMAGE_CHUNK_DELAY_MS = 20;
const IMAGE_RETRY_DELAY_MS = 1200;
const IMAGE_MAX_RETRIES = 4;
const IMAGE_TRANSFER_TTL_MS = 60000;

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
    } catch {}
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
let roomHostId = null;
let hostFailoverTimer = null;
let sessionCloseTimer = null;
let sessionClosing = false;
let pendingAttachments = [];

const knownRoomMeta = new Map();
const roomCryptoKeyCache = new Map();
const blockedMessageUsers = new Set();
const forceMutedVoiceUsers = new Set();
const pendingImageTransfers = new Map();
const sentImageCache = new Map();

let micStream = null;
let audioCtx = null;
let analyserNode = null;
let meterBuffer = null;
let meterTimer = null;
let lastBroadcastSpeaking = false;

const seenPackets = new Map();
const transportStatus = {
    peerjs: "connecting",
    emqx: "connecting",
    hivemq: "connecting",
    mosquitto: "connecting",
    ntfy_main: "connecting"
};

let lastPacketInfo = "No packets received yet";
let activePeer = null;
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
const msgBoxEl = document.querySelector(".msgbox");
const imagesAttachedEl = document.querySelector(".images-attached");
const attachImgBtn = document.querySelector(".attachimg");
const msgInputEl = document.querySelector(".msginput");
const msgSendBtn = document.querySelector(".msgsend");
const callControlBtn = document.getElementById("callControlBtn");
const muteControlBtn = document.getElementById("muteControlBtn");
const pickupIcon = document.getElementById("pickup");
const hangupIcon = document.getElementById("hangup");
const unmuteIcon = document.getElementById("unmute");
const muteIcon = document.getElementById("mute");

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

const imageFileInput = document.createElement("input");
imageFileInput.type = "file";
imageFileInput.accept = "image/*";
imageFileInput.multiple = false;
imageFileInput.hidden = true;
document.body.appendChild(imageFileInput);

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

function sanitizeImageList(rawImages) {
    if (!Array.isArray(rawImages)) return [];
    return rawImages
        .filter(src => typeof src === "string" && /^data:image\/[a-z0-9.+-]+;base64,/i.test(src) && src.length <= MAX_IMAGE_CHARS * 1.5)
        .slice(0, MAX_ATTACHED_IMAGES);
}

function encodeImageFile(file) {
    return new Promise(resolve => {
        if (!file || !file.type.startsWith("image/")) {
            resolve(null);
            return;
        }
        const reader = new FileReader();
        reader.onload = () => {
            const rawDataUrl = reader.result;
            if (typeof rawDataUrl !== "string") {
                resolve(null);
                return;
            }
            const img = new Image();
            img.onload = () => {
                let scale = 1;
                if (img.width > MAX_IMAGE_DIMENSION || img.height > MAX_IMAGE_DIMENSION) {
                    scale = Math.min(MAX_IMAGE_DIMENSION / img.width, MAX_IMAGE_DIMENSION / img.height);
                }
                const canvas = document.createElement("canvas");
                const ctx = canvas.getContext("2d");
                if (!ctx) {
                    resolve(rawDataUrl.length <= MAX_IMAGE_CHARS ? rawDataUrl : null);
                    return;
                }

                const qualities = [0.6, 0.45, 0.3];
                const scales = [scale, scale * 0.75, scale * 0.5];

                for (const s of scales) {
                    const w = Math.max(1, Math.round(img.width * s));
                    const h = Math.max(1, Math.round(img.height * s));
                    canvas.width = w;
                    canvas.height = h;
                    ctx.clearRect(0, 0, w, h);
                    ctx.drawImage(img, 0, 0, w, h);

                    for (const q of qualities) {
                        const candidate = canvas.toDataURL("image/jpeg", q);
                        if (candidate.length <= MAX_IMAGE_CHARS) {
                            resolve(candidate);
                            return;
                        }
                    }
                }

                const fallback = canvas.toDataURL("image/jpeg", 0.22);
                resolve(fallback.length <= MAX_IMAGE_CHARS * 1.25 ? fallback : null);
            };
            img.onerror = () => resolve(null);
            img.src = rawDataUrl;
        };
        reader.onerror = () => resolve(null);
        reader.readAsDataURL(file);
    });
}

function renderAttachmentPreviews() {
    if (!imagesAttachedEl) return;
    imagesAttachedEl.innerHTML = "";
    pendingAttachments.forEach((src, index) => {
        const img = document.createElement("img");
        img.src = src;
        img.alt = `Attachment ${index + 1}`;
        img.title = "Click to remove image";
        img.addEventListener("click", () => {
            pendingAttachments.splice(index, 1);
            renderAttachmentPreviews();
        });
        imagesAttachedEl.appendChild(img);
    });
}

function clearPendingAttachments() {
    pendingAttachments = [];
    renderAttachmentPreviews();
}

async function addAttachedFiles(fileList) {
    const files = Array.from(fileList || []).filter(f => f && f.type && f.type.startsWith("image/"));
    if (files.length === 0) return;

    pendingAttachments = [];
    const encoded = await encodeImageFile(files[0]);
    if (encoded) {
        pendingAttachments.push(encoded);
    } else {
        lastPacketInfo = "Image too large to attach over relay";
    }
    renderAttachmentPreviews();
}

function clearImageTransferTimer(transfer) {
    if (transfer?.retryTimer) {
        clearTimeout(transfer.retryTimer);
        transfer.retryTimer = null;
    }
}

function pruneStaleImageTransfers() {
    const now = Date.now();
    for (const [transferId, entry] of pendingImageTransfers.entries()) {
        if (now - entry.updatedAt > IMAGE_TRANSFER_TTL_MS) {
            clearImageTransferTimer(entry);
            pendingImageTransfers.delete(transferId);
        }
    }
    for (const [transferId, cached] of sentImageCache.entries()) {
        if (now - cached.ts > IMAGE_TRANSFER_TTL_MS) {
            sentImageCache.delete(transferId);
        }
    }
}

function splitDataUrlIntoChunks(dataUrl, chunkSize = IMAGE_CHUNK_SIZE) {
    if (typeof dataUrl !== "string" || !dataUrl.startsWith("data:image/")) return [];
    const chunks = [];
    for (let i = 0; i < dataUrl.length; i += chunkSize) {
        chunks.push(dataUrl.slice(i, i + chunkSize));
    }
    return chunks;
}

function upsertRoomMessage(roomName, msgObj) {
    const clean = ensureRoom(roomName);
    const roomData = state.rooms[clean];
    const idx = roomData.messages.findIndex(m => m.id === msgObj.id);
    if (idx >= 0) {
        roomData.messages[idx] = {
            ...roomData.messages[idx],
            ...msgObj,
            images: sanitizeImageList(msgObj.images ?? roomData.messages[idx].images)
        };
    } else {
        roomData.messages.push({
            ...msgObj,
            images: sanitizeImageList(msgObj.images)
        });
        roomData.messages.sort((a, b) => (a.ts || 0) - (b.ts || 0));
    }
}

async function sendSpecificChunks(roomName, transferId, messageId, author, ts, chunks, indices) {
    for (let i = 0; i < indices.length; i++) {
        const index = indices[i];
        if (!Number.isInteger(index) || index < 0 || index >= chunks.length) continue;
        lastPacketInfo = `Sending img chunk ${index + 1}/${chunks.length}`;
        await broadcastPacket("img_chunk", {
            transferId,
            messageId,
            author,
            ts,
            index,
            total: chunks.length,
            chunk: chunks[index]
        }, roomName, { skipGlobalPresence: true });
        if (i < indices.length - 1) {
            await sleep(IMAGE_CHUNK_DELAY_MS);
        }
    }
}

async function sendChunkedImage(roomName, messageId, dataUrl, author, ts) {
    const chunks = splitDataUrlIntoChunks(dataUrl);
    if (chunks.length === 0) return;

    const transferId = `${messageId}_img`;
    sentImageCache.set(transferId, {
        roomName,
        messageId,
        author,
        ts,
        chunks,
        sentAt: Date.now()
    });

    const allIndices = chunks.map((_, idx) => idx);
    await sendSpecificChunks(roomName, transferId, messageId, author, ts, chunks, allIndices);
}

function scheduleMissingChunkRetry(transferId) {
    const transfer = pendingImageTransfers.get(transferId);
    if (!transfer) return;
    clearImageTransferTimer(transfer);

    if (transfer.retries >= IMAGE_MAX_RETRIES) return;

    transfer.retryTimer = setTimeout(() => {
        const current = pendingImageTransfers.get(transferId);
        if (!current || current.receivedCount >= current.total) return;

        const missing = [];
        for (let i = 0; i < current.total; i++) {
            if (current.chunks[i] === null) {
                missing.push(i);
            }
        }
        if (missing.length === 0) return;

        current.retries += 1;
        lastPacketInfo = `Requesting ${missing.length} missing img chunks`;
        broadcastPacket("img_chunk_req", {
            transferId: current.transferId,
            messageId: current.messageId,
            missing
        }, current.roomName, { skipGlobalPresence: true });

        scheduleMissingChunkRetry(transferId);
    }, IMAGE_RETRY_DELAY_MS);
}

async function handleIncomingChunkRequest(packet) {
    const data = packet.data || {};
    const transferId = typeof data.transferId === "string" ? data.transferId : "";
    const missing = Array.isArray(data.missing) ? data.missing : [];
    if (!transferId || missing.length === 0) return;

    const cached = sentImageCache.get(transferId);
    if (!cached) return;

    const validIndices = missing
        .filter(idx => Number.isInteger(idx) && idx >= 0 && idx < cached.chunks.length)
        .slice(0, 32);
    if (validIndices.length === 0) return;

    await sendSpecificChunks(
        cached.roomName,
        transferId,
        cached.messageId,
        cached.author,
        cached.ts,
        cached.chunks,
        validIndices
    );
}

function handleIncomingImageChunk(packet) {
    pruneStaleImageTransfers();
    const data = packet.data || {};
    const transferId = typeof data.transferId === "string" ? data.transferId : "";
    const messageId = typeof data.messageId === "string" ? data.messageId : transferId;
    const index = Number.isInteger(data.index) ? data.index : -1;
    const total = Number.isInteger(data.total) ? data.total : 0;
    const chunk = typeof data.chunk === "string" ? data.chunk : "";

    if (!transferId || !messageId || index < 0 || total <= 0 || index >= total || !chunk) {
        return;
    }

    const roomName = ensureRoom(packet.room);
    let transfer = pendingImageTransfers.get(transferId);
    if (!transfer) {
        transfer = {
            transferId,
            roomName,
            messageId,
            senderId: packet.senderId,
            author: (data.author || packet.senderName || "Anonymous").slice(0, 20),
            ts: Number(data.ts) || packet.ts || Date.now(),
            total,
            chunks: new Array(total).fill(null),
            receivedCount: 0,
            retries: 0,
            retryTimer: null,
            updatedAt: Date.now()
        };
        pendingImageTransfers.set(transferId, transfer);
    }

    if (transfer.total !== total) return;

    if (transfer.chunks[index] === null) {
        transfer.chunks[index] = chunk;
        transfer.receivedCount += 1;
    }
    transfer.updatedAt = Date.now();
    lastPacketInfo = `Receiving img chunk ${transfer.receivedCount}/${transfer.total}`;

    if (transfer.receivedCount === transfer.total) {
        clearImageTransferTimer(transfer);
        const assembled = transfer.chunks.join("");
        pendingImageTransfers.delete(transferId);
        const validImages = sanitizeImageList([assembled]);
        if (validImages.length === 0) return;

        const roomData = state.rooms[roomName];
        const existing = roomData.messages.find(m => m.id === transfer.messageId);
        if (existing) {
            existing.images = sanitizeImageList([...(existing.images || []), ...validImages]);
        } else {
            upsertRoomMessage(roomName, {
                id: transfer.messageId,
                senderId: transfer.senderId,
                author: transfer.author,
                text: "",
                images: validImages,
                ts: transfer.ts,
                sending: false
            });
        }

        lastPacketInfo = `Assembled img [${transfer.messageId.slice(-8)}]`;
        if (state.currentRoom === roomName) {
            renderRoom();
        }
    } else {
        scheduleMissingChunkRetry(transferId);
    }
}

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

function saveState() {
    try {
        localStorage.setItem(STORAGE_KEY, JSON.stringify({
            favoriteRooms: state.favoriteRooms || []
        }));
    } catch {}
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

function stopMicCapture() {
    clearInterval(meterTimer);
    meterTimer = null;
    if (micStream) {
        micStream.getTracks().forEach(t => t.stop());
        micStream = null;
    }
    if (audioCtx) {
        audioCtx.close().catch(() => {});
        audioCtx = null;
    }
    analyserNode = null;
    meterBuffer = null;
    speaking = false;
    lastBroadcastSpeaking = false;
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
                noiseSuppression: true,
                autoGainControl: true
            },
            video: false
        });
        applyMicTrackMuteState();

        const AudioContextCtor = window.AudioContext || window.webkitAudioContext;
        if (!AudioContextCtor) return;
        audioCtx = new AudioContextCtor();
        if (audioCtx.state === "suspended") {
            await audioCtx.resume().catch(() => {});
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
    const plainPayload = {
        senderName: getActiveUsername(),
        ...(data || {}),
        peerId: activePeer?.id || null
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
        return !sections.room?.hidden && hasLoggedIn && state.currentRoom === roomName;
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
    if (!sections.room?.hidden && hasLoggedIn && state.currentRoom === clean) {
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
        images: [],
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

function removePeerFromRoom(roomName, senderId, remotePeerId = null) {
    const clean = ensureRoom(roomName);
    onlinePeersByRoom.get(clean)?.delete(senderId);

    if (remotePeerId && peerConnections.has(remotePeerId)) {
        const conn = peerConnections.get(remotePeerId);
        peerConnections.delete(remotePeerId);
        try {
            conn.close();
        } catch {}
    }

    rebuildRoomParticipants(clean);
    syncPublicCounts();
    renderTopbar();
    if (state.currentRoom === clean) {
        renderRoom();
    }
    handleRoomHostDeparture(clean, senderId);
}

async function verifyAndConsumePacket(rawPacket, viaRelay) {
    if (!rawPacket || typeof rawPacket !== "object") return;
    if (!rawPacket.packetId || !rawPacket.tag || !rawPacket.room || !rawPacket.type || !rawPacket.enc) return;

    const dedupeKey = `${rawPacket.packetId}:${rawPacket.tag}`;
    if (seenPackets.has(dedupeKey)) {
        lastPacketInfo = `Dropped duplicate ${rawPacket.type} via ${viaRelay} [tag ${rawPacket.tag.slice(0, 8)}]`;
        return;
    }

    const expectedTag = await computePacketTag(rawPacket);
    if (expectedTag !== rawPacket.tag) {
        return;
    }

    const decrypted = await decryptRoomPayload(rawPacket.room, rawPacket.enc);
    if (!decrypted || typeof decrypted !== "object") {
        return;
    }

    seenPackets.set(dedupeKey, Date.now());
    pruneSeenPackets();
    lastPacketInfo = `Accepted encrypted ${rawPacket.type} via ${viaRelay} [tag ${rawPacket.tag.slice(0, 8)}]`;

    if (decrypted.peerId && rawPacket.senderId !== CLIENT_ID && rawPacket.type !== "leave") {
        knownPeerIds.add(decrypted.peerId);
        connectToKnownPeer(decrypted.peerId);
    }

    if (rawPacket.senderId === CLIENT_ID) {
        return;
    }

    applyIncomingPacket({
        ...rawPacket,
        senderName: decrypted.senderName || "Anonymous",
        data: decrypted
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
            password: typeof roomMeta.password === "string" ? roomMeta.password : (existingMeta?.password || ""),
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
        removePeerFromRoom(roomName, packet.senderId, packet.data?.peerId || null);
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
        const text = typeof packet.data?.text === "string" ? packet.data.text.slice(0, 400) : "";
        const images = sanitizeImageList(packet.data?.images);
        if (text.trim() || images.length > 0) {
            const existing = roomData.messages.find(m => m.id === msgId);
            if (!existing) {
                upsertRoomMessage(roomName, {
                    id: msgId,
                    senderId: packet.senderId,
                    author: (packet.senderName || "Anonymous").slice(0, 20),
                    text,
                    images,
                    ts: packet.ts || Date.now(),
                    sending: false
                });
            } else if (images.length > 0) {
                existing.images = sanitizeImageList([...(existing.images || []), ...images]);
            }
        }
    } else if (packet.type === "img_chunk") {
        handleIncomingImageChunk(packet);
    } else if (packet.type === "img_chunk_req") {
        handleIncomingChunkRequest(packet);
    } else if (packet.type === "sync_request") {
        if (!sections.room?.hidden && state.currentRoom === roomName) {
            broadcastPacket("presence", {
                vc: getLocalVcPayload(),
                roomMeta: getRoomMetaPayload(roomName)
            });
            const recent = roomData.messages.filter(m => !m.sending && !m.system).slice(-25);
            if (recent.length > 0) {
                broadcastPacket("history_sync", { messages: recent });
            }
        }
    } else if (packet.type === "history_sync") {
        const incoming = Array.isArray(packet.data?.messages) ? packet.data.messages : [];
        let added = false;
        incoming.forEach(m => {
            if (!m?.id) return;
            const text = typeof m.text === "string" ? m.text.slice(0, 400) : "";
            const images = sanitizeImageList(m.images);
            if (!text.trim() && images.length === 0) return;
            if (!roomData.messages.some(existing => existing.id === m.id)) {
                roomData.messages.push({
                    id: m.id,
                    senderId: m.senderId || "",
                    author: String(m.author || "Anonymous").slice(0, 20),
                    text,
                    images,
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
        password: r.password || remoteMeta?.password || "",
        maxUsers: r.maxUsers || remoteMeta?.maxUsers || 0,
        creatorAnon: typeof r.creatorAnon === "boolean" ? r.creatorAnon : Boolean(remoteMeta?.creatorAnon)
    };
}

async function dispatchSignedPacket(packet, targetRoom, options = {}) {
    const serialized = JSON.stringify(packet);
    const slug = roomSlug(targetRoom);
    const deliveries = [];

    for (const conn of peerConnections.values()) {
        if (conn.open) {
            deliveries.push(
                Promise.resolve().then(() => {
                    conn.send(packet);
                }).catch(() => {})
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
                        if (!options.skipGlobalPresence) {
                            client.publish("chatsysv2/global/presence", serialized, { qos: 0 });
                        }
                    } catch {
                        resolve();
                    }
                })
            );
        }
    }

    for (const srv of NTFY_SERVERS) {
        deliveries.push(
            fetch(`${srv.base}/chatsysv2_${slug}`, {
                method: "POST",
                body: serialized
            }).then(res => {
                if (res.ok) transportStatus[srv.id] = "online";
            }).catch(() => {
                transportStatus[srv.id] = "degraded";
            })
        );
    }

    if (deliveries.length > 0) {
        await Promise.allSettled(deliveries);
    }
}

async function broadcastPacket(type, data, targetRoom = state.currentRoom, options = {}) {
    if (!targetRoom) return null;
    const packet = await createSignedPacket(targetRoom, type, data);
    seenPackets.set(`${packet.packetId}:${packet.tag}`, Date.now());
    await dispatchSignedPacket(packet, targetRoom, options);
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
                client.subscribe("chatsysv2/global/presence");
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

            client.on("message", (_topic, payload) => {
                try {
                    const parsed = JSON.parse(payload.toString());
                    verifyAndConsumePacket(parsed, broker.id);
                } catch {}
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
        } catch {}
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
                } catch {}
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

function bindPeerConnection(conn) {
    if (!conn || !conn.peer || conn.peer === activePeer?.id || peerConnections.has(conn.peer)) return;
    peerConnections.set(conn.peer, conn);

    conn.on("open", () => {
        transportStatus.peerjs = "online";
        broadcastPacket("presence", {
            vc: getLocalVcPayload(),
            roomMeta: state.currentRoom ? getRoomMetaPayload(state.currentRoom) : null
        });
    });

    conn.on("data", data => {
        verifyAndConsumePacket(data, "peerjs");
    });

    conn.on("close", () => {
        peerConnections.delete(conn.peer);
    });

    conn.on("error", () => {
        peerConnections.delete(conn.peer);
    });
}

function connectToKnownPeer(remotePeerId) {
    if (!activePeer || !activePeer.open || !remotePeerId || remotePeerId === activePeer.id || peerConnections.has(remotePeerId)) {
        return;
    }
    try {
        const conn = activePeer.connect(remotePeerId, { reliable: true });
        bindPeerConnection(conn);
    } catch {}
}

function destroyPeerInstance() {
    if (activePeer) {
        try {
            activePeer.destroy();
        } catch {}
        activePeer = null;
    }
    peerConnections.clear();
}

function createPeerInstance(desiredId = null) {
    if (typeof Peer === "undefined") return;
    destroyPeerInstance();

    const peer = desiredId ? new Peer(desiredId) : new Peer();
    activePeer = peer;

    peer.on("open", () => {
        transportStatus.peerjs = "online";
        for (const id of knownPeerIds) {
            connectToKnownPeer(id);
        }
        broadcastPacket("presence", {
            vc: getLocalVcPayload(),
            roomMeta: state.currentRoom ? getRoomMetaPayload(state.currentRoom) : null
        });
        refreshOverlayInfo();
    });

    peer.on("connection", conn => {
        bindPeerConnection(conn);
    });

    peer.on("error", err => {
        if (desiredId && err?.type === "unavailable-id") {
            createPeerInstance(null);
            return;
        }
        transportStatus.peerjs = "fallback";
    });
}

function setupPeerMesh(roomName) {
    if (!roomName) return;
    const slug = roomSlug(roomName);
    const hostId = `chatsysv2_host_${slug}`;
    createPeerInstance(hostId);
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
    clearPendingAttachments();
    roomHostId = null;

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
                } catch {}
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
    destroyPeerInstance();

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

function probeRoomExistence(roomName, timeoutMs = 900) {
    const clean = (roomName || "").trim().slice(0, 20);
    return new Promise(resolve => {
        if (!clean) {
            resolve(false);
            return;
        }
        if (isKnownRoom(clean)) {
            resolve(true);
            return;
        }

        const slug = roomSlug(clean);
        const tempSources = [];
        let settled = false;

        const finish = () => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            tempSources.forEach(fn => {
                try {
                    fn();
                } catch {}
            });
            resolve(isKnownRoom(clean));
        };

        const timer = setTimeout(finish, timeoutMs);

        for (const client of mqttClients.values()) {
            if (client && client.connected) {
                const topic = `chatsysv2/rooms/${slug}`;
                const onMsg = (t, payload) => {
                    if (t !== topic) return;
                    try {
                        const parsed = JSON.parse(payload.toString());
                        verifyAndConsumePacket(parsed, "mqtt_probe").then(() => {
                            if (isKnownRoom(clean)) finish();
                        });
                    } catch {}
                };
                try {
                    client.subscribe(topic);
                    client.on("message", onMsg);
                    tempSources.push(() => {
                        try {
                            client.off("message", onMsg);
                        } catch {}
                    });
                } catch {}
            }
        }

        for (const srv of NTFY_SERVERS) {
            try {
                const es = new EventSource(`${srv.base}/chatsysv2_${slug}/sse`);
                es.onmessage = event => {
                    try {
                        const envelope = JSON.parse(event.data);
                        if (envelope?.message) {
                            const packet = JSON.parse(envelope.message);
                            verifyAndConsumePacket(packet, srv.id).then(() => {
                                if (isKnownRoom(clean)) finish();
                            });
                        }
                    } catch {}
                };
                tempSources.push(() => {
                    try {
                        es.close();
                    } catch {}
                });
            } catch {}
        }

        broadcastPacket("sync_request", {
            vc: getLocalVcPayload(),
            roomMeta: state.currentRoom ? getRoomMetaPayload(state.currentRoom) : null
        }, clean);
    });
}

function openRoomWarningsIfNeeded(roomName, onProceed) {
    const clean = ensureRoom(roomName);
    const meta = knownRoomMeta.get(clean) || state.rooms[clean] || {};
    const isAnon = Boolean(meta.creatorAnon);
    const isPasswordless = !(meta.password || "");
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

async function requestJoinRoom(roomName) {
    const clean = (roomName || "").trim().slice(0, 20);
    if (!clean) {
        startLoadingIntoRoom("Public 1");
        return;
    }

    const exists = await probeRoomExistence(clean);
    if (!exists) {
        pendingRoomName = clean;
        if (createRoomPasswordInput) createRoomPasswordInput.value = "";
        if (createRoomMaxUsersInput) createRoomMaxUsersInput.value = "";
        openOverlay(createRoomPopup);
        return;
    }

    const meta = knownRoomMeta.get(clean) || state.rooms[clean] || {};
    const maxUsers = Number(meta.maxUsers) || 0;
    if (maxUsers > 0 && getRoomActiveCount(clean) >= maxUsers) {
        return;
    }

    const requiredPassword = meta.password || "";
    if (requiredPassword) {
        pendingRoomName = clean;
        if (roomPasswordInput) roomPasswordInput.value = "";
        openOverlay(roomPasswordPopup);
        return;
    }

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
        updateCallButtonUI();
        return;
    }

    const clean = ensureRoom(roomName);
    state.currentRoom = clean;
    rebuildRoomParticipants(clean);
    const roomData = state.rooms[clean];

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

        const canvas = document.createElement("canvas");
        canvas.className = "message-img";

        const authorEl = document.createElement("p");
        authorEl.className = "message-name";
        authorEl.textContent = msg.author;

        wrapper.appendChild(canvas);
        wrapper.appendChild(authorEl);

        const textStr = typeof msg.text === "string" ? msg.text : "";
        if (textStr.trim().length > 0) {
            const contentEl = document.createElement("p");
            contentEl.className = "message-content";
            contentEl.style.color = msg.sending ? "var(--hr)" : "";
            const lines = textStr.split("\n");
            lines.forEach((line, i) => {
                contentEl.appendChild(document.createTextNode(line));
                if (i < lines.length - 1) {
                    contentEl.appendChild(document.createElement("br"));
                }
            });
            wrapper.appendChild(contentEl);
        }

        const msgImages = sanitizeImageList(msg.images);
        msgImages.forEach(src => {
            const imgEl = document.createElement("img");
            imgEl.className = "message-content-img";
            imgEl.src = src;
            imgEl.alt = "Attached image";
            imgEl.loading = "lazy";
            wrapper.appendChild(imgEl);
        });

        messagesEl.appendChild(wrapper);
    });

    messagesEl.scrollTop = messagesEl.scrollHeight;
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
        transportStatusText.textContent = `Relays online: ${activeCount}/${totalCount} | ${lastPacketInfo}`;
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
        });
    }
}

function startLoadingIntoRoom(roomName) {
    const target = ensureRoom(roomName);
    clearInterval(loadingTimer);
    clearHostTimers();
    clearPendingAttachments();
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
        }
    }, 60);
}

async function sendCurrentMessage() {
    if (sessionClosing) return;
    const rawText = msgInputEl.value;
    const trimmed = rawText.trim();
    const attachedImages = [...pendingAttachments];
    if ((!trimmed && attachedImages.length === 0) || !state.currentRoom) return;

    const roomName = ensureRoom(state.currentRoom);
    if (!isPublicRoom(roomName) && !getCurrentRoomHostId(roomName)) return;

    const roomData = state.rooms[roomName];
    const cleanText = trimmed ? rawText.slice(0, 400) : "";
    const author = getActiveUsername();
    const msgTs = Date.now();
    const tempId = `${CLIENT_ID}_${msgTs}_${Math.random().toString(36).slice(2, 8)}`;

    const messageEntry = {
        id: tempId,
        senderId: CLIENT_ID,
        author,
        text: cleanText,
        images: attachedImages,
        ts: msgTs,
        sending: true
    };

    roomData.messages.push(messageEntry);
    msgInputEl.value = "";
    msgInputEl.style.height = "auto";
    clearPendingAttachments();
    renderRoom();

    if (cleanText.length > 0) {
        const packet = await createSignedPacket(roomName, "chat", {
            text: cleanText,
            vc: getLocalVcPayload()
        });
        packet.packetId = tempId;
        packet.ts = msgTs;
        packet.tag = await computePacketTag(packet);

        seenPackets.set(`${packet.packetId}:${packet.tag}`, Date.now());
        lastPacketInfo = `Encrypting & sending chat [tag ${packet.tag.slice(0, 8)}]`;

        await dispatchSignedPacket(packet, roomName);
    }

    for (const imgDataUrl of attachedImages) {
        await sendChunkedImage(roomName, tempId, imgDataUrl, author, msgTs);
    }

    messageEntry.sending = false;
    lastPacketInfo = attachedImages.length > 0
        ? `Sent chunked image message [${tempId.slice(-8)}]`
        : `Sent encrypted chat [${tempId.slice(-8)}]`;
    renderRoom();
}

attachImgBtn?.addEventListener("click", () => {
    if (pendingAttachments.length >= MAX_ATTACHED_IMAGES) return;
    imageFileInput.value = "";
    imageFileInput.click();
});

imageFileInput.addEventListener("change", async () => {
    if (imageFileInput.files?.length) {
        await addAttachedFiles(imageFileInput.files);
    }
    imageFileInput.value = "";
});

msgInputEl?.addEventListener("paste", async e => {
    const items = Array.from(e.clipboardData?.items || []);
    const imageFiles = items
        .filter(item => item.kind === "file" && item.type.startsWith("image/"))
        .map(item => item.getAsFile())
        .filter(Boolean);
    if (imageFiles.length > 0) {
        e.preventDefault();
        await addAttachedFiles(imageFiles);
    }
});

msgBoxEl?.addEventListener("dragover", e => {
    if (Array.from(e.dataTransfer?.types || []).includes("Files")) {
        e.preventDefault();
    }
});

msgBoxEl?.addEventListener("drop", async e => {
    const files = Array.from(e.dataTransfer?.files || []).filter(f => f.type.startsWith("image/"));
    if (files.length > 0) {
        e.preventDefault();
        await addAttachedFiles(files);
    }
});

enterRoomPasswordBtn?.addEventListener("click", () => {
    const target = pendingRoomName;
    if (!target) {
        closeOverlays();
        return;
    }
    const meta = knownRoomMeta.get(target) || state.rooms[target] || {};
    const expected = meta.password || "";
    const entered = (roomPasswordInput?.value || "").trim();
    if (expected && entered !== expected) {
        if (roomPasswordInput) roomPasswordInput.value = "";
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

    const exists = await probeRoomExistence(target);
    if (exists) {
        closeOverlays();
        requestJoinRoom(target);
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
    knownRoomMeta.set(clean, { password: pw, maxUsers, creatorAnon, updatedAt: Date.now() });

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
        roomMeta: state.currentRoom ? getRoomMetaPayload(state.currentRoom) : null
    });
});

muteControlBtn?.addEventListener("click", () => {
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
        roomMeta: state.currentRoom ? getRoomMetaPayload(state.currentRoom) : null
    });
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
    clearPendingAttachments();
    for (const tr of pendingImageTransfers.values()) {
        clearImageTransferTimer(tr);
    }
    pendingImageTransfers.clear();
    sentImageCache.clear();
    blockedMessageUsers.clear();
    forceMutedVoiceUsers.clear();
    roomHostId = null;
    inCall = false;
    muted = false;
    forceMuted = false;
    speaking = false;
    hasLoggedIn = false;
    try {
        localStorage.removeItem(STORAGE_KEY);
    } catch {}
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
        broadcastPacket("leave", {});
    }
});

setupMqttTransports();

heartbeatInterval = setInterval(() => {
    pruneStalePeers();
    pruneStaleImageTransfers();
    if (hasLoggedIn && state.currentRoom) {
        broadcastPacket("presence", {
            vc: getLocalVcPayload(),
            roomMeta: getRoomMetaPayload(state.currentRoom)
        });
    }
}, 5000);

syncPublicCounts();
renderTopbar();
renderRoom();
showSection(hasLoggedIn ? "idEntry" : "login");