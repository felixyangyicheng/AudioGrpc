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
            this.stream = await navigator.mediaDevices.getUserMedia({ audio: true });

            const options = {
                mimeType: mimeType || 'audio/webm;codecs=opus'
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
    }
};
