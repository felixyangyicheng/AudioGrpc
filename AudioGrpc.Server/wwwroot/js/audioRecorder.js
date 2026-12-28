// ── Audio Recorder (gRPC Audio Mode) ──────────────────────
// Records microphone audio and sends chunks to the gRPC audio stream.
// The Blazor C# code manages the gRPC stream; this JS just captures audio.

window.audioRecorder = {
    mediaRecorder: null,
    audioContext: null,
    stream: null,
    onChunkCallback: null,
    isRecording: false,

    // ── Start Recording ─────────────────────────────────────
    // mimeType: 'audio/webm' or 'audio/opus'
    // onChunk: function(blob) called when data is available
    async startRecording(mimeType, dotNetRef, methodName) {
        try {
            // Voice-optimised capture constraints (echo cancellation, noise
            // suppression, auto gain) - same as the WebRTC path.
            this.stream = await navigator.mediaDevices.getUserMedia({
                audio: {
                    echoCancellation: true,
                    noiseSuppression: true,
                    autoGainControl: true
                }
            });

            const options = {
                mimeType: mimeType || 'audio/webm;codecs=opus',
                // 32 kbps Opus is transparent for voice and cuts the relay
                // bandwidth several-fold versus MediaRecorder defaults.
                audioBitsPerSecond: 32000
            };

            // Fallback if mime type not supported
            if (!MediaRecorder.isTypeSupported(options.mimeType)) {
                console.warn('MIME type not supported:', options.mimeType);
                options.mimeType = 'audio/webm';
            }

            this.mediaRecorder = new MediaRecorder(this.stream, options);

            this.mediaRecorder.ondataavailable = (event) => {
                if (event.data.size > 0 && dotNetRef) {
                    dotNetRef.invokeMethodAsync(methodName || 'OnAudioData', event.data);
                }
            };

            this.mediaRecorder.start(100); // Collect data every 100ms
            this.isRecording = true;
            return true;
        } catch (err) {
            console.error('startRecording error:', err);
            return false;
        }
    },

    // ── Stop Recording ──────────────────────────────────────
    stopRecording() {
        if (this.mediaRecorder && this.mediaRecorder.state !== 'inactive') {
            this.mediaRecorder.stop();
        }
        if (this.stream) {
            this.stream.getTracks().forEach(t => t.stop());
        }
        if (this.audioContext) {
            this.audioContext.close();
        }
        this.isRecording = false;
        this.mediaRecorder = null;
        this.stream = null;
        this.audioContext = null;
    },

    // ── Play Remote Audio Stream ────────────────────────────
    // Creates an audio element and feeds remote MediaStream to it
    playRemoteStream(stream) {
        const audioEl = document.createElement('audio');
        audioEl.srcObject = stream;
        audioEl.autoplay = true;
        audioEl.controls = false;
        audioEl.style.display = 'none';
        document.body.appendChild(audioEl);
        return true;
    },

    // ── Create Audio Element for Remote Playback ────────────
    createRemoteAudioElement(streamId) {
        const existing = document.getElementById(streamId);
        if (existing) return existing;

        const audio = document.createElement('audio');
        audio.id = streamId;
        audio.autoplay = true;
        audio.controls = false;
        audio.style.display = 'none';
        document.body.appendChild(audio);
        return audio;
    },

    // ── Check if recording is active ────────────────────────
    getRecordingState() {
        return this.isRecording;
    },

    // ── Remote Audio Playback (gRPC audio mode) ─────────────────
    // MediaRecorder emits fragmented WebM: only the first fragment carries
    // the container header, so per-fragment decodeAudioData fails for
    // everything after it. Use MediaSource + SourceBuffer so fragments
    // append into one continuous, gapless stream.
    // `data` may be a base64 string, ArrayBuffer, or Uint8Array.
    _remote: null,

    _toUint8(data) {
        if (data instanceof Uint8Array) return data;
        if (data instanceof ArrayBuffer) return new Uint8Array(data);
        if (typeof data === 'string') {
            const bin = atob(data);
            const u8 = new Uint8Array(bin.length);
            for (let i = 0; i < bin.length; i++) u8[i] = bin.charCodeAt(i);
            return u8;
        }
        return new Uint8Array(0);
    },

    playRemoteAudio(data, mimeType) {
        try {
            // Zero-length fragments (e.g. the client's stream-registration
            // probe) carry no media — skip them before touching MediaSource.
            const bytes = this._toUint8(data);
            if (bytes.length === 0) return;

            if (!this._remote) {
                const mediaSource = new MediaSource();
                const audio = document.createElement('audio');
                audio.id = 'remoteAudioGrpc';
                audio.autoplay = true;
                audio.style.display = 'none';
                document.body.appendChild(audio);
                audio.src = URL.createObjectURL(mediaSource);

                const state = {
                    mediaSource, audio, sourceBuffer: null, ready: false, queue: [],
                    appendedCount: 0, playStarted: false, firstAppendAt: null
                };
                this._remote = state;

                mediaSource.addEventListener('sourceopen', () => {
                    try {
                        const sb = mediaSource.addSourceBuffer(mimeType || 'audio/webm;codecs=opus');
                        state.sourceBuffer = sb;
                        state.ready = true;
                        sb.addEventListener('updateend', () => this._flushRemote());
                        this._flushRemote();
                    } catch (err) {
                        console.warn('addSourceBuffer failed:', err);
                    }
                });
            }

            this._remote.queue.push(bytes);
            this._flushRemote();
        } catch (err) {
            console.error('playRemoteAudio error:', err);
        }
    },

    // ── Playback start threshold (jitter cushion) ───────────
    // Starting playback on the very first fragment stutters whenever the
    // network jitters. Wait until ~2 fragments (~200 ms of audio) are
    // buffered, or 500 ms after the first append so sparse audio (long
    // silence gaps) still starts playing.
    _maybeStartPlayback(r) {
        if (r.playStarted || !r.ready || r.appendedCount === 0) return;

        const enoughBuffer = r.appendedCount >= 2;
        const timedOut = r.firstAppendAt !== null && Date.now() - r.firstAppendAt > 500;
        if (enoughBuffer || timedOut) {
            r.playStarted = true;
            r.audio.play().catch(() => { /* autoplay policy may defer */ });
        }
    },

    _flushRemote() {
        const r = this._remote;
        if (!r || !r.ready || !r.sourceBuffer || r.sourceBuffer.updating) return;
        this._maybeStartPlayback(r);
        if (r.queue.length === 0) return;

        // Trim buffered ranges older than ~30 s so memory stays bounded.
        try {
            const buffered = r.sourceBuffer.buffered;
            if (buffered.length > 0 && r.audio.currentTime - buffered.start(0) > 30) {
                r.sourceBuffer.remove(0, r.audio.currentTime - 10);
                return; // remove() triggers updateend -> flush again
            }
        } catch (e) { /* ignore trim errors */ }

        const next = r.queue.shift();
        try {
            r.sourceBuffer.appendBuffer(next);
            r.appendedCount++;
            if (r.appendedCount === 1) r.firstAppendAt = Date.now();
        } catch (err) {
            console.warn('appendBuffer failed (quota/codec):', err);
        }
    },

    stopRemoteAudio() {
        const r = this._remote;
        if (!r) return;
        this._remote = null;
        try {
            r.queue.length = 0;
            r.audio.pause();
            if (r.mediaSource.readyState === 'open') r.mediaSource.endOfStream();
            URL.revokeObjectURL(r.audio.src);
            r.audio.remove();
        } catch (e) { /* ignore cleanup errors */ }
    }
};
