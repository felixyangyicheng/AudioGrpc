// ── WebRTC Interop Bridge ──────────────────────────────────
// This script provides JS functions callable from C# via IJSRuntime.
// It mirrors the existing AudioWebRTC webrtcInterop.js pattern.

window.webrtcInterop = {
    peerConnections: {},

    // ── Audio capture constraints ───────────────────────────
    // Voice-optimised defaults: echo cancellation, noise suppression and
    // automatic gain control make a large quality difference in calls.
    audioConstraints() {
        return {
            echoCancellation: true,
            noiseSuppression: true,
            autoGainControl: true
        };
    },

    // ── Get User Media ──────────────────────────────────────
    async getUserMedia(audioConstraints) {
        try {
            const constraints = audioConstraints || { audio: this.audioConstraints() };
            const stream = await navigator.mediaDevices.getUserMedia(constraints);
            return true;
        } catch (err) {
            console.error('getUserMedia error:', err);
            return false;
        }
    },

    // ── Create Peer Connection ───────────────────────────────
    createPeerConnection(callId, config) {
        const pcConfig = config || {
            iceServers: [
                { urls: 'stun:stun.l.google.com:19302' },
                { urls: 'stun:stun.voiparound.com' }
            ]
        };

        const pc = new RTCPeerConnection(pcConfig);
        this.peerConnections[callId] = pc;

        // Get local audio stream (voice-optimised constraints)
        navigator.mediaDevices.getUserMedia({ audio: this.audioConstraints() })
            .then(stream => {
                stream.getTracks().forEach(track => pc.addTrack(track, stream));
            });

        return pc;
    },

    // ── Create Offer ─────────────────────────────────────────
    async createOffer(callId) {
        const pc = this.peerConnections[callId];
        if (!pc) throw new Error('No peer connection for ' + callId);

        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);
        return JSON.stringify(offer);
    },

    // ── Create Answer ───────────────────────────────────────
    async createAnswer(callId) {
        const pc = this.peerConnections[callId];
        if (!pc) throw new Error('No peer connection for ' + callId);

        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);
        return JSON.stringify(answer);
    },

    // ── Set Remote Description ──────────────────────────────
    async setRemoteDescription(callId, sdpJson) {
        const pc = this.peerConnections[callId];
        if (!pc) throw new Error('No peer connection for ' + callId);

        try {
            const desc = JSON.parse(sdpJson);
            await pc.setRemoteDescription(new RTCSessionDescription(desc));
        } catch (err) {
            console.warn('setRemoteDescription failed:', err);
        }
    },

    // ── Add ICE Candidate ───────────────────────────────────
    async addIceCandidate(callId, candidateJson) {
        const pc = this.peerConnections[callId];
        if (!pc) return;

        try {
            const candidate = JSON.parse(candidateJson);
            await pc.addIceCandidate(new RTCIceCandidate(candidate));
        } catch (err) {
            // ICE candidates can arrive before the remote description or be
            // malformed after a reconnect — non-fatal, skip them.
            console.warn('addIceCandidate skipped:', err);
        }
    },

    // ── Close Peer Connection ───────────────────────────────
    closePeerConnection(callId) {
        const pc = this.peerConnections[callId];
        if (pc) {
            pc.close();
            delete this.peerConnections[callId];
        }
    },

    // ── Set up ICE callback ─────────────────────────────────
    setupIceCallback(callId, dotNetRef) {
        const pc = this.peerConnections[callId];
        if (!pc) return;

        pc.onicecandidate = (event) => {
            if (event.candidate) {
                dotNetRef.invokeMethodAsync('OnIceCandidate', JSON.stringify(event.candidate));
            }
        };

        pc.ontrack = (event) => {
            // Attach the remote stream to the audio element so it is audible.
            const stream = event.streams[0];
            if (stream) {
                const el = document.getElementById('remoteAudio');
                if (el) {
                    el.srcObject = stream;
                    el.play().catch(() => { /* autoplay policy may defer */ });
                }
            }
            dotNetRef.invokeMethodAsync('OnRemoteTrack', stream ? true : false);
        };
    }
};
