import { createSocket } from "node:dgram";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";

import { expect, test } from "./transport_fixtures.mjs";
import { WS_CLOSE_CODE } from "../dist/protocol_contract.js";

import {
    broadcast,
    connectPeer,
    createChannel,
    createConnectToken,
    createPeerPage,
    disconnectPeer,
    latestBroadcastUpdate,
    latestInfoUpdate,
    latestTrackUpdate,
    localSenderEncodings,
    localUploads,
    forceRelay,
    observeNegotiationNeeded,
    observeNegotiations,
    pauseStream,
    peerLocalDescriptionSdp,
    peerMediaDiagnostics,
    peerSnapshot,
    publishSyntheticAudio,
    publishSyntheticCamera,
    publishSyntheticScreen,
    receivedAudioPackets,
    reconnectPeer,
    roomUserInfo,
    selectedRoute,
    setStreamDownload,
    setStreamLayout,
    spawnLiveServer,
    streamDiagnostics,
    updateInfo,
    waitForDecodedRemoteVideoFrame
} from "./live_server_helpers.mjs";

const PUBLISHER_SESSION_ID = 41;
const REPAIRED_RID_EXTENSION = "urn:ietf:params:rtp-hdrext:sdes:repaired-rtp-stream-id";
const SUBSCRIBER_SESSION_ID = 42;
const STUN_MAGIC_COOKIE = 0x2112a442;
const UPLOAD_STOP_DWELL_MS = 1_000;
const UPLOAD_SAMPLE_MS = 1_000;

test("unresponsive STUN does not block the initial answer", async ({ browserName, context }) => {
    test.skip(browserName !== "chromium", "Chromium-specific ICE gathering regression");
    test.setTimeout(15_000);
    const stun = createSocket("udp4");
    let listening = false;
    let stunRequests = 0;
    stun.on("message", (message) => {
        if (message.length >= 20 && message.readUInt32BE(4) === STUN_MAGIC_COOKIE) {
            stunRequests += 1;
        }
    });

    try {
        stun.bind(0, "127.0.0.1");
        await once(stun, "listening");
        listening = true;
        const channelUuid = await createChannel();
        const peer = await createPeerPage(context);

        await connectPeer(peer, {
            channelUuid,
            iceServers: [{ urls: `stun:127.0.0.1:${stun.address().port}` }],
            jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
        });

        await expect.poll(() => stunRequests).toBeGreaterThan(0);
        await expect
            .poll(async () => (await peerSnapshot(peer)).peerConnectionState, { timeout: 8_000 })
            .toBe("connected");
        const snapshot = await peerSnapshot(peer);
        expect(snapshot.state).toBe("connected");
    } finally {
        if (listening) {
            const closed = once(stun, "close");
            stun.close();
            await closed;
        }
    }
});

test("media flows through the TURN listener", async ({ browserName, context, transport }) => {
    test.skip(transport !== "udp", "a relayed peer never uses the ICE-TCP candidate");
    test.setTimeout(60_000);
    const server = await spawnLiveServer({
        // Firefox does not pair its loopback host candidate with a public relay address.
        announcedIp: "203.0.113.10",
        bindPort: 18097,
        rtcMinPort: 28744,
        rtcMaxPort: 28775,
        turnCredential: { username: "playwright", credential: "turn-password" }
    });
    try {
        const channelUuid = await createChannel({ httpBaseUrl: server.httpBaseUrl });
        const join = async (sessionId) => {
            const page = await createPeerPage(context);
            await forceRelay(page);
            await connectPeer(page, {
                channelUuid,
                iceServers: server.iceServers,
                jwt: createConnectToken(channelUuid, sessionId),
                url: server.wsUrl
            });
            await expect.poll(async () => (await peerSnapshot(page)).state).toBe("connected");
            return page;
        };
        const publisher = await join(PUBLISHER_SESSION_ID);
        const subscriber = await join(SUBSCRIBER_SESSION_ID);
        const camera = await publishSyntheticCamera(publisher, "turn-camera");
        await expect
            .poll(
                async () =>
                    (await peerSnapshot(subscriber)).consumers[String(PUBLISHER_SESSION_ID)]?.camera
            )
            .toMatchObject({ readyState: "live" });
        await waitForDecodedRemoteVideoFrame(
            subscriber,
            PUBLISHER_SESSION_ID,
            "camera",
            browserName === "chromium" ? { expectedPixel: camera.fillPixel } : {}
        );
        for (const page of [publisher, subscriber]) {
            expect(await selectedRoute(page)).toMatchObject({
                candidateType: "relay",
                relayProtocol: "tcp"
            });
        }
    } finally {
        await server.stop();
    }
});

test("default VP8 camera pauses and resumes without renegotiation", async ({
    browserName,
    context
}) => {
    test.setTimeout(60_000);
    const channelUuid = await createChannel();
    const publisher = await createPeerPage(context);
    const negotiations = observeNegotiations(publisher);
    const subscriber = await createPeerPage(context);

    await connectPeer(publisher, {
        channelUuid,
        jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
    });
    await connectPeer(subscriber, {
        channelUuid,
        jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
    await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");

    await expectCommittedPauseResume({
        browserName,
        channelUuid,
        firstLabel: "camera-one",
        negotiations,
        publisher,
        resumedLabel: "camera-two",
        streamType: "camera",
        subscriber
    });
    await expect
        .poll(async () => localSenderEncodings(publisher, "camera"))
        .toEqual([
            {
                active: true,
                maxBitrate: 150000,
                rid: "lo",
                scaleResolutionDownBy: 4
            },
            {
                active: true,
                maxBitrate: 800000,
                rid: "mid",
                scaleResolutionDownBy: 2
            },
            {
                active: true,
                maxBitrate: 4000000,
                rid: "hi",
                scaleResolutionDownBy: 1
            }
        ]);
    await expect.poll(async () => peerLocalDescriptionSdp(publisher)).not.toBeNull();
    const sdp = await peerLocalDescriptionSdp(publisher);
    const video = parseVideoCodecAnswer(sdp);

    expect(video.vp8PayloadTypes.size).toBeGreaterThan(0);
    expect(video.hasSendRidLo).toBeTruthy();
    expect(video.hasSendRidHi).toBeTruthy();
    expect(video.hasSendSimulcastLoMidHi).toBeTruthy();
});

test("browser compatibility upload and download flows survive live-server replacement", async ({
    context
}) => {
    const channelUuid = await createChannel();
    const publisher = await createPeerPage(context);
    const subscriber = await createPeerPage(context);

    await connectPeer(publisher, {
        channelUuid,
        jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
    });
    await connectPeer(subscriber, {
        channelUuid,
        jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
    await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");

    await publishSyntheticCamera(publisher, "initial-camera");

    await expectCameraTrackUpdate(subscriber, PUBLISHER_SESSION_ID, true);

    await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "camera", false);

    await expectCameraTrackUpdate(subscriber, PUBLISHER_SESSION_ID, false);

    const replacement = await createPeerPage(context);
    await connectPeer(replacement, {
        channelUuid,
        jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(replacement)).state).toBe("connected");
    await expect
        .poll(async () => {
            const snapshot = await peerSnapshot(publisher);
            return snapshot.stateChanges.at(-1);
        })
        .toEqual({
            cause: "kicked",
            state: "closed"
        });
    await expect
        .poll(async () => {
            const snapshot = await peerSnapshot(subscriber);
            return snapshot.updates.filter(
                (update) =>
                    update.name === "disconnect" &&
                    update.payload.sessionId === PUBLISHER_SESSION_ID
            ).length;
        })
        .toBeGreaterThan(0);

    await publishSyntheticCamera(replacement, "replacement-camera");

    await expectCameraTrackUpdate(subscriber, PUBLISHER_SESSION_ID, false);

    await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "camera", true);

    await expectCameraTrackUpdate(subscriber, PUBLISHER_SESSION_ID, true);

    await disconnectPeer(replacement);

    await expect
        .poll(async () => (await peerSnapshot(subscriber)).consumers["41"]?.camera ?? null)
        .toBeNull();
});

test("late-joining subscriber receives the already-live publication", async ({ context }) => {
    const channelUuid = await createChannel();
    const publisher = await createPeerPage(context);
    await connectPeer(publisher, {
        channelUuid,
        jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
    await publishSyntheticCamera(publisher, "live-before-join");

    const subscriber = await createPeerPage(context);
    await connectPeer(subscriber, {
        channelUuid,
        jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");
    await expect
        .poll(async () => latestTrackUpdate(subscriber, PUBLISHER_SESSION_ID, "camera"))
        .toMatchObject(cameraTrackUpdateExpectation(PUBLISHER_SESSION_ID, true));
    await expect
        .poll(async () => {
            return (
                (await peerSnapshot(subscriber)).consumers[String(PUBLISHER_SESSION_ID)]?.camera ??
                null
            );
        })
        .toMatchObject({
            enabled: true,
            kind: "video",
            readyState: "live"
        });
});

test("uploads stop without consumers and each new subscriber decodes them", async ({
    browserName,
    context
}) => {
    test.setTimeout(120_000);
    const firefox = browserName === "firefox";
    const server = await spawnLiveServer({
        bindPort: firefox ? 18096 : 18095,
        rtcMinPort: firefox ? 28712 : 28680,
        rtcMaxPort: firefox ? 28743 : 28711,
        uploadStopDwellMs: UPLOAD_STOP_DWELL_MS
    });
    try {
        const channelUuid = await createChannel({
            authKey: server.authKey,
            httpBaseUrl: server.httpBaseUrl
        });
        const join = async (page, sessionId) => {
            await connectPeer(page, {
                channelUuid,
                jwt: createConnectToken(channelUuid, sessionId),
                url: server.wsUrl
            });
            await expect.poll(async () => (await peerSnapshot(page)).state).toBe("connected");
        };
        const publisher = await createPeerPage(context);
        // Packets per second of each stream over one sample once all streams
        // send or all stop, with the capture state at its end.
        const expectUploads = async (sending) => {
            let sample;
            await expect
                .poll(
                    async () => {
                        const before = await localUploads(publisher);
                        await delay(UPLOAD_SAMPLE_MS);
                        const after = await localUploads(publisher);
                        sample = Object.fromEntries(
                            Object.entries(after).map(([streamType, upload]) => [
                                streamType,
                                {
                                    ...upload,
                                    packetsPerSecond:
                                        ((upload.packetsSent - before[streamType].packetsSent) *
                                            1000) /
                                        UPLOAD_SAMPLE_MS
                                }
                            ])
                        );
                        return Object.values(sample).map((upload) => upload.packetsPerSecond > 0);
                    },
                    { timeout: 20_000 }
                )
                .toEqual([sending, sending, sending]);
            for (const upload of Object.values(sample)) {
                expect(upload).toMatchObject({ enabled: true, readyState: "live" });
            }
            return Object.fromEntries(
                Object.entries(sample).map(([streamType, upload]) => [
                    streamType,
                    upload.packetsPerSecond
                ])
            );
        };
        // Milliseconds from joining until camera and screen frames decode and
        // audio packets arrive.
        const subscribe = async (sessionId) => {
            const subscriber = await createPeerPage(context);
            const joinedAt = Date.now();
            await join(subscriber, sessionId);
            for (const streamType of ["camera", "screen"]) {
                await expect
                    .poll(
                        async () =>
                            (await peerSnapshot(subscriber)).consumers[
                                String(PUBLISHER_SESSION_ID)
                            ]?.[streamType]
                    )
                    .toMatchObject({ readyState: "live" });
                await waitForDecodedRemoteVideoFrame(subscriber, PUBLISHER_SESSION_ID, streamType);
            }
            // The publisher's audio also resumes for a consumed camera, since
            // speaker detection needs it. Only received packets prove delivery.
            await expect
                .poll(() => receivedAudioPackets(subscriber, PUBLISHER_SESSION_ID))
                .toBeGreaterThan(0);
            return { subscriber, firstMediaMs: Date.now() - joinedAt };
        };
        const unsubscribe = async (subscriber) => {
            await disconnectPeer(subscriber);
            await subscriber.close();
        };

        await join(publisher, PUBLISHER_SESSION_ID);
        await publishSyntheticAudio(publisher, "demand-audio");
        await publishSyntheticCamera(publisher, "demand-camera");
        await publishSyntheticScreen(publisher, "demand-screen");
        const first = await subscribe(SUBSCRIBER_SESSION_ID);
        const sendingPacketsPerSecond = await expectUploads(true);
        await unsubscribe(first.subscriber);
        const stoppedPacketsPerSecond = await expectUploads(false);

        const afterLeave = await subscribe(SUBSCRIBER_SESSION_ID + 1);
        await expectUploads(true);
        await unsubscribe(afterLeave.subscriber);
        await expectUploads(false);

        const stateChangeCount = (await peerSnapshot(publisher)).stateChanges.length;
        await reconnectPeer(publisher);
        await expect
            .poll(async () =>
                (await peerSnapshot(publisher)).stateChanges
                    .slice(stateChangeCount)
                    .map((change) => change.state)
            )
            .toEqual(expect.arrayContaining(["recovering", "connected"]));
        // The new peer connection uploads until the room's stop reaches it.
        await expect
            .poll(async () =>
                Object.values(await localUploads(publisher)).every(
                    (upload) => upload.packetsSent > 0
                )
            )
            .toBe(true);
        await expectUploads(false);
        const afterReconnect = await subscribe(SUBSCRIBER_SESSION_ID + 2);
        await expectUploads(true);

        test.info().annotations.push({
            type: "upload demand",
            description: JSON.stringify({
                browserName,
                sendingPacketsPerSecond,
                stoppedPacketsPerSecond,
                firstMediaMs: first.firstMediaMs,
                firstMediaAfterLeaveMs: afterLeave.firstMediaMs,
                firstMediaAfterReconnectMs: afterReconnect.firstMediaMs
            })
        });
    } finally {
        await server.stop();
    }
});

test("a publisher joining after another left takes its sections as one sync group", async ({
    browserName,
    context
}) => {
    test.setTimeout(60_000);
    const bystanderSessionId = 43;
    const joinerSessionId = 44;
    const channelUuid = await createChannel();
    const subscriber = await createPeerPage(context);
    const leaver = await createPeerPage(context);
    const bystander = await createPeerPage(context);
    const joiner = await createPeerPage(context);
    const connect = async (page, sessionId) => {
        await connectPeer(page, {
            channelUuid,
            jwt: createConnectToken(channelUuid, sessionId)
        });
        await expect.poll(async () => (await peerSnapshot(page)).state).toBe("connected");
    };
    const publishPair = async (page, sessionId, label) => {
        await publishSyntheticAudio(page, `${label}-audio`);
        const camera = await publishSyntheticCamera(page, `${label}-camera`);
        await expectTrackUpdate(subscriber, sessionId, "audio", true, "audio");
        await expectCameraTrackUpdate(subscriber, sessionId, true);
        return camera;
    };
    // A track event precedes the answer that sets the direction.
    const negotiatedSections = async (sessionId) => {
        await expect
            .poll(() => remoteSections(subscriber, sessionId))
            .toMatchObject({
                audio: { direction: "recvonly" },
                camera: { direction: "recvonly" }
            });
        return remoteSections(subscriber, sessionId);
    };

    await connect(subscriber, SUBSCRIBER_SESSION_ID);
    await stopTracksOfDepartedSessions(subscriber);
    await connect(leaver, PUBLISHER_SESSION_ID);
    await connect(bystander, bystanderSessionId);
    await publishPair(leaver, PUBLISHER_SESSION_ID, "leaver");
    await publishPair(bystander, bystanderSessionId, "bystander");

    const leaverSections = await negotiatedSections(PUBLISHER_SESSION_ID);
    const bystanderSections = await negotiatedSections(bystanderSessionId);
    expect(leaverSections.camera.stream).toBe(leaverSections.audio.stream);
    expect(bystanderSections.camera.stream).toBe(bystanderSections.audio.stream);
    expect(bystanderSections.audio.stream).not.toBe(leaverSections.audio.stream);
    const transceiverCount = await remoteTransceiverCount(subscriber);

    await disconnectPeer(leaver);
    await expect
        .poll(async () => (await peerSnapshot(subscriber)).consumers[String(PUBLISHER_SESSION_ID)])
        .toBeUndefined();
    const leaverAudioSsrcs = (await inboundStreams(subscriber, leaverSections.audio.mid)).map(
        ({ ssrc }) => ssrc
    );

    await connect(joiner, joinerSessionId);
    const joinerCamera = await publishPair(joiner, joinerSessionId, "joiner-two");

    // The joiner's pair is on the leaver's sections with live tracks of its
    // own, so it shares their stream and the bystander keeps a stream of its own.
    await expect.poll(() => remoteSections(subscriber, joinerSessionId)).toEqual(leaverSections);
    expect(await remoteSections(subscriber, bystanderSessionId)).toEqual(bystanderSections);
    expect(await remoteTransceiverCount(subscriber)).toBe(transceiverCount);

    const frame = await waitForDecodedRemoteVideoFrame(
        subscriber,
        joinerSessionId,
        "camera",
        browserName === "chromium" ? { expectedPixel: joinerCamera.fillPixel } : {}
    );
    expect(frame.width).toBeGreaterThan(0);
    expect(frame.height).toBeGreaterThan(0);
    // The section receives the joiner's microphone on a stream of its own.
    await expect
        .poll(async () =>
            (await inboundStreams(subscriber, leaverSections.audio.mid)).some(
                ({ packetsReceived, ssrc }) =>
                    packetsReceived > 0 && !leaverAudioSsrcs.includes(ssrc)
            )
        )
        .toBe(true);
});

test("audio and screen streams publish, pause and clean up independently", async ({
    browserName,
    context
}) => {
    test.setTimeout(60_000);
    const channelUuid = await createChannel();
    const publisher = await createPeerPage(context);
    const negotiations = observeNegotiations(publisher);
    const subscriber = await createPeerPage(context);

    await connectPeer(publisher, {
        channelUuid,
        jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
    });
    await connectPeer(subscriber, {
        channelUuid,
        jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
    await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");

    await publishSyntheticAudio(publisher, "synthetic-audio");

    await expectTrackUpdate(subscriber, PUBLISHER_SESSION_ID, "audio", true, "audio");
    await expect
        .poll(async () => {
            return (
                (await peerSnapshot(subscriber)).consumers[String(PUBLISHER_SESSION_ID)]?.audio ??
                null
            );
        })
        .toMatchObject({
            enabled: true,
            kind: "audio",
            readyState: "live"
        });

    await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "audio", false);

    await expectTrackUpdate(subscriber, PUBLISHER_SESSION_ID, "audio", false, "audio");

    await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "audio", true);

    await expectTrackUpdate(subscriber, PUBLISHER_SESSION_ID, "audio", true, "audio");

    await expectCommittedPauseResume({
        browserName,
        channelUuid,
        firstLabel: "screen-one",
        negotiations,
        publisher,
        resumedLabel: "screen-two",
        streamType: "screen",
        subscriber
    });
    await expect
        .poll(async () => localSenderEncodings(publisher, "screen"))
        .toEqual([
            {
                active: true,
                maxBitrate: 150000,
                rid: "lo",
                scaleResolutionDownBy: 4
            },
            {
                active: true,
                maxBitrate: 800000,
                rid: "mid",
                scaleResolutionDownBy: 2
            },
            {
                active: true,
                maxBitrate: 4000000,
                rid: "hi",
                scaleResolutionDownBy: 1
            }
        ]);

    await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "screen", false);

    await expectTrackUpdate(subscriber, PUBLISHER_SESSION_ID, "screen", false, "video");

    await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "screen", true);

    await expectTrackUpdate(subscriber, PUBLISHER_SESSION_ID, "screen", true, "video");

    await disconnectPeer(publisher);

    await expect
        .poll(async () => (await peerSnapshot(subscriber)).consumers["41"]?.audio ?? null)
        .toBeNull();
    await expect
        .poll(async () => (await peerSnapshot(subscriber)).consumers["41"]?.screen ?? null)
        .toBeNull();
});

test("broadcast and info fanout through the browser bundle", async ({ context }) => {
    const channelUuid = await createChannel();
    const publisher = await createPeerPage(context);
    const subscriber = await createPeerPage(context);

    await connectPeer(publisher, {
        channelUuid,
        jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID)
    });
    await connectPeer(subscriber, {
        channelUuid,
        jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID)
    });

    await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
    await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");

    await broadcast(publisher, {
        kind: "sequence",
        sequence: 17
    });

    await expect
        .poll(async () => latestBroadcastUpdate(subscriber, PUBLISHER_SESSION_ID))
        .toMatchObject({
            name: "broadcast",
            payload: {
                message: {
                    kind: "sequence",
                    sequence: 17
                },
                senderId: PUBLISHER_SESSION_ID
            }
        });

    await updateInfo(
        publisher,
        {
            isRaisingHand: true,
            isTalking: true
        },
        { needRefresh: true }
    );

    await expect
        .poll(async () => latestInfoUpdate(subscriber, PUBLISHER_SESSION_ID))
        .toMatchObject({
            name: "info_change",
            payload: {
                [String(PUBLISHER_SESSION_ID)]: {
                    isRaisingHand: true,
                    isTalking: true
                }
            }
        });
});

test("server queue overflow recovers sticky publish subscribe and info intents", async ({
    browserName,
    context
}, testInfo) => {
    test.setTimeout(60_000);
    const server = await spawnLiveServer({
        bindPort: browserName === "firefox" ? 18090 : 18089,
        rtcMinPort: browserName === "firefox" ? 28456 : 28424,
        rtcMaxPort: browserName === "firefox" ? 28487 : 28455,
        // Chromium can leave hi idle for these cameras. Keep even the probe
        // ceiling below hi so recovery does not depend on that encoder starting.
        maxBitrateOut: 1_000_000,
        maxVideoBitrate: 4_000_000,
        outboundQueueByteCapacity: 8 * 1024
    });
    const { httpBaseUrl } = server;
    try {
        const channelUuid = await createChannel({ httpBaseUrl });
        const publisher = await createPeerPage(context);
        const subscriber = await createPeerPage(context);
        await connectPeer(publisher, {
            channelUuid,
            jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID),
            url: server.wsUrl
        });
        await connectPeer(subscriber, {
            channelUuid,
            jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID),
            url: server.wsUrl
        });
        await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
        await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");
        await publishSyntheticCamera(publisher, "recovery-publisher-camera", {
            width: 640,
            height: 360
        });
        await expectCameraTrackUpdate(subscriber, PUBLISHER_SESSION_ID, true);
        await publishSyntheticCamera(subscriber, "recovery-subscriber-camera", {
            width: 640,
            height: 360
        });
        await expectCameraTrackUpdate(publisher, SUBSCRIBER_SESSION_ID, true);
        await setStreamDownload(publisher, SUBSCRIBER_SESSION_ID, "camera", true, "featured");
        await updateInfo(
            publisher,
            {
                isCameraOn: true,
                isRaisingHand: true
            },
            { needRefresh: true }
        );
        await expect
            .poll(() =>
                streamDiagnostics({
                    httpBaseUrl,
                    consumerSessionId: PUBLISHER_SESSION_ID,
                    producerSessionId: SUBSCRIBER_SESSION_ID,
                    roomId: channelUuid,
                    streamType: "camera"
                })
            )
            .toMatchObject({
                subscription: {
                    layoutRole: "featured",
                    state: "active",
                    selection: { selectedRid: "mid" }
                }
            });
        await Promise.all([
            waitForDecodedRemoteVideoFrame(publisher, SUBSCRIBER_SESSION_ID, "camera"),
            waitForDecodedRemoteVideoFrame(subscriber, PUBLISHER_SESSION_ID, "camera")
        ]);
        await publisher.evaluate(() => {
            const harness = globalThis.__liveHarness;
            const socket = harness.client._runtime._socketSession._activeSocket;
            socket.addEventListener(
                "close",
                ({ code }) => {
                    harness.closeCode = code;
                },
                { once: true }
            );
        });
        // One valid broadcast exceeds the queue budget without depending on socket timing.
        await broadcast(subscriber, { payload: "x".repeat(12 * 1024) });
        await expect
            .poll(() => publisher.evaluate(() => globalThis.__liveHarness.closeCode))
            .toBe(WS_CLOSE_CODE.OVERLOADED);
        await expect
            .poll(async () => (await fetch(`${httpBaseUrl}/metrics`)).text())
            .toContain('osfu_ws_user_loop_exits_total{reason="outbound_queue_overflow"} 1\n');
        await expect
            .poll(async () => {
                const snapshot = await peerSnapshot(publisher);
                return snapshot.stateChanges.some((change) => change.state === "recovering");
            })
            .toBeTruthy();
        await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
        await setStreamDownload(subscriber, PUBLISHER_SESSION_ID, "camera", true, "featured");
        await expect
            .poll(
                () =>
                    streamDiagnostics({
                        httpBaseUrl,
                        consumerSessionId: PUBLISHER_SESSION_ID,
                        producerSessionId: SUBSCRIBER_SESSION_ID,
                        roomId: channelUuid,
                        streamType: "camera"
                    }),
                { timeout: 15_000 }
            )
            .toMatchObject({
                subscription: {
                    layoutRole: "featured",
                    state: "active",
                    selection: { selectedRid: "mid" }
                }
            });
        await expect
            .poll(
                () =>
                    roomUserInfo({
                        httpBaseUrl,
                        roomId: channelUuid,
                        sessionId: PUBLISHER_SESSION_ID
                    }),
                {
                    timeout: 15_000
                }
            )
            .toMatchObject({
                isCameraOn: true,
                isRaisingHand: true
            });
        await expect
            .poll(() => streamState(channelUuid, "camera", httpBaseUrl))
            .toMatchObject({
                publication: { active: true },
                subscription: { state: "active" }
            });
        await expect
            .poll(async () => (await peerSnapshot(publisher)).consumers["42"]?.camera)
            .toMatchObject({ readyState: "live" });
        await expect
            .poll(async () => (await peerSnapshot(subscriber)).consumers["41"]?.camera)
            .toMatchObject({ readyState: "live" });
        try {
            await Promise.all([
                waitForDecodedRemoteVideoFrame(publisher, SUBSCRIBER_SESSION_ID, "camera"),
                waitForDecodedRemoteVideoFrame(subscriber, PUBLISHER_SESSION_ID, "camera")
            ]);
        } catch (error) {
            const [publisherPeer, subscriberPeer, publisherStream, subscriberStream] =
                await Promise.allSettled([
                    peerMediaDiagnostics(publisher),
                    peerMediaDiagnostics(subscriber),
                    streamDiagnostics({
                        httpBaseUrl,
                        consumerSessionId: PUBLISHER_SESSION_ID,
                        producerSessionId: SUBSCRIBER_SESSION_ID,
                        roomId: channelUuid,
                        streamType: "camera"
                    }),
                    streamDiagnostics({
                        httpBaseUrl,
                        consumerSessionId: SUBSCRIBER_SESSION_ID,
                        producerSessionId: PUBLISHER_SESSION_ID,
                        roomId: channelUuid,
                        streamType: "camera"
                    })
                ]);
            await testInfo
                .attach("recovery-media-diagnostics", {
                    body: JSON.stringify({
                        publisherPeer,
                        subscriberPeer,
                        publisherStream,
                        subscriberStream
                    }),
                    contentType: "application/json"
                })
                .catch(() => null);
            throw error;
        }
    } finally {
        await server.stop();
    }
});

test("H264-only live publish applies RID simulcast and renders when supported", async ({
    browserName,
    context
}) => {
    test.skip(
        browserName === "firefox",
        "the bundled Playwright Firefox build does not render the current H264-only live flow"
    );
    const server = await spawnLiveServer({
        bindPort: 18084,
        rtcMinPort: 28264,
        rtcMaxPort: 28295,
        codecFlags: { h264: true, vp8: false }
    });
    try {
        const channelUuid = await createChannel({
            authKey: server.authKey,
            httpBaseUrl: server.httpBaseUrl
        });
        const publisher = await createPeerPage(context);
        const subscriber = await createPeerPage(context);

        await connectPeer(publisher, {
            channelUuid,
            jwt: createConnectToken(channelUuid, PUBLISHER_SESSION_ID),
            url: server.wsUrl
        });
        await connectPeer(subscriber, {
            channelUuid,
            jwt: createConnectToken(channelUuid, SUBSCRIBER_SESSION_ID),
            url: server.wsUrl
        });

        await expect.poll(async () => (await peerSnapshot(publisher)).state).toBe("connected");
        await expect.poll(async () => (await peerSnapshot(subscriber)).state).toBe("connected");

        await publishSyntheticCamera(publisher, "h264-simulcast");

        await expectCameraTrackUpdate(subscriber, PUBLISHER_SESSION_ID, true);
        await expect
            .poll(async () => localSenderEncodings(publisher, "camera"))
            .toEqual([
                {
                    active: true,
                    maxBitrate: 150000,
                    rid: "lo",
                    scaleResolutionDownBy: undefined
                },
                {
                    active: true,
                    maxBitrate: 800000,
                    rid: "mid",
                    scaleResolutionDownBy: undefined
                },
                {
                    active: true,
                    maxBitrate: 4000000,
                    rid: "hi",
                    scaleResolutionDownBy: undefined
                }
            ]);
        await expect.poll(async () => peerLocalDescriptionSdp(publisher)).not.toBeNull();
        const sdp = await peerLocalDescriptionSdp(publisher);
        const video = parseVideoCodecAnswer(sdp);

        expect(video.h264PayloadTypes.size).toBeGreaterThan(0);
        expect(video.vp8PayloadTypes.size).toBe(0);
        expect(video.hasSendRidLo).toBeTruthy();
        expect(video.hasSendRidHi).toBeTruthy();
        expect(video.hasSendSimulcastLoMidHi).toBeTruthy();
    } finally {
        await server.stop();
    }
});

test("live browser negotiation enables video recovery for optional codecs", async ({
    browserName,
    context
}) => {
    const liveServerPorts =
        browserName === "firefox"
            ? {
                  bindPort: 18083,
                  rtcMaxPort: 28263,
                  rtcMinPort: 28232
              }
            : {
                  bindPort: 18082,
                  rtcMaxPort: 28231,
                  rtcMinPort: 28200
              };
    const server = await spawnLiveServer({
        bindPort: liveServerPorts.bindPort,
        rtcMinPort: liveServerPorts.rtcMinPort,
        rtcMaxPort: liveServerPorts.rtcMaxPort,
        codecFlags: { h264: true, vp9: true }
    });
    try {
        const channelUuid = await createChannel({
            authKey: server.authKey,
            httpBaseUrl: server.httpBaseUrl
        });
        const peer = await createPeerPage(context);
        await connectPeer(peer, {
            channelUuid,
            jwt: createConnectToken(channelUuid, 77),
            url: server.wsUrl
        });

        await expect.poll(async () => (await peerSnapshot(peer)).state).toBe("connected");
        await expect.poll(async () => peerLocalDescriptionSdp(peer)).not.toBeNull();
        const sdp = await peerLocalDescriptionSdp(peer);
        const codecs = parseVideoCodecAnswer(sdp);

        expect(codecs.videoCodecPayloadTypes.size).toBeGreaterThan(0);
        if (codecs.h264PayloadTypes.size > 0) {
            expect(codecs.h264Variants).toEqual(
                new Set([
                    "packetization-mode=0;profile-level-id=42001f",
                    "packetization-mode=0;profile-level-id=42e01f",
                    "packetization-mode=0;profile-level-id=4d001f",
                    "packetization-mode=1;profile-level-id=42001f",
                    "packetization-mode=1;profile-level-id=42e01f",
                    "packetization-mode=1;profile-level-id=4d001f"
                ])
            );
        }
        if (codecs.vp9Profiles.size > 0) {
            expect(codecs.vp9Profiles).toEqual(new Set(["0", "2"]));
        }
        expect(codecs.genericNackPayloadTypes).toEqual(codecs.videoCodecPayloadTypes);
        expect(codecs.hasRepairedRidExtension).toBeTruthy();
        expect(codecs.rtxAssociations.size).toBe(codecs.videoCodecPayloadTypes.size);
        expect(new Set(codecs.rtxAssociations.keys())).toEqual(codecs.rtxPayloadTypes);
        expect(new Set(codecs.rtxAssociations.values())).toEqual(codecs.videoCodecPayloadTypes);
        expect(codecs.audioRepairAttributes).toEqual([]);
    } finally {
        await server.stop();
    }
});

async function expectCommittedPauseResume({
    browserName,
    channelUuid,
    firstLabel,
    httpBaseUrl,
    negotiations,
    publisher,
    resumedLabel,
    streamType,
    subscriber
}) {
    const firstTrack = await publishSyntheticStream(publisher, streamType, firstLabel);
    const activeDiagnostics = await expectStreamActivity(
        subscriber,
        channelUuid,
        streamType,
        true,
        httpBaseUrl
    );

    const negotiationNeeded = await observeNegotiationNeeded(publisher);
    const negotiationNeededCount = await negotiationNeeded();
    const negotiationCount = negotiations.count();
    const identity = streamIdentity(activeDiagnostics);

    await pauseStream(publisher, streamType);
    const pausedDiagnostics = await expectStreamActivity(
        subscriber,
        channelUuid,
        streamType,
        false,
        httpBaseUrl
    );

    expect(streamIdentity(pausedDiagnostics)).toEqual(identity);
    expect(await negotiationNeeded()).toBe(negotiationNeededCount);
    expect(negotiations.count()).toBe(negotiationCount);

    const resumedTrack = await publishSyntheticStream(publisher, streamType, resumedLabel);
    const resumedDiagnostics = await expectStreamActivity(
        subscriber,
        channelUuid,
        streamType,
        true,
        httpBaseUrl
    );

    expect(streamIdentity(resumedDiagnostics)).toEqual(identity);
    expect(await negotiationNeeded()).toBe(negotiationNeededCount);
    expect(negotiations.count()).toBe(negotiationCount);

    if (browserName === "chromium") {
        const frame = await waitForDecodedRemoteVideoFrame(
            subscriber,
            PUBLISHER_SESSION_ID,
            streamType,
            {
                expectedPixel: resumedTrack.fillPixel
            }
        );
        expect(frame.width).toBeGreaterThan(0);
        expect(frame.height).toBeGreaterThan(0);
        expect(frame.pixel.alpha).toBe(255);
        expect(pixelDistance(frame.pixel, firstTrack.fillPixel)).toBeGreaterThan(96);
    }
}

async function expectStreamActivity(subscriber, roomId, streamType, active, httpBaseUrl) {
    const state = active ? "active" : "inactive";
    await expect
        .poll(() => streamState(roomId, streamType, httpBaseUrl))
        .toMatchObject({
            publication: { active },
            source: {
                active,
                encodings: expect.arrayContaining([
                    expect.objectContaining({ encodingId: expect.any(Number) })
                ]),
                mid: expect.any(String),
                sourceId: expect.any(Number)
            },
            subscription: { state }
        });
    await expectTrackUpdate(subscriber, PUBLISHER_SESSION_ID, streamType, active, "video");

    const presenceField = streamType === "camera" ? "isCameraOn" : "isScreenSharingOn";
    await expect
        .poll(() => roomUserInfo({ httpBaseUrl, roomId, sessionId: PUBLISHER_SESSION_ID }))
        .toMatchObject({
            [presenceField]: active
        });
    await expect
        .poll(() => latestInfoUpdate(subscriber, PUBLISHER_SESSION_ID))
        .toMatchObject({
            payload: {
                [String(PUBLISHER_SESSION_ID)]: {
                    [presenceField]: active
                }
            }
        });

    return streamState(roomId, streamType, httpBaseUrl);
}

function streamState(roomId, streamType, httpBaseUrl) {
    return streamDiagnostics({
        consumerSessionId: SUBSCRIBER_SESSION_ID,
        httpBaseUrl,
        producerSessionId: PUBLISHER_SESSION_ID,
        roomId,
        streamType
    });
}

function publishSyntheticStream(page, streamType, label) {
    return streamType === "camera"
        ? publishSyntheticCamera(page, label)
        : publishSyntheticScreen(page, label);
}

function streamIdentity({ publication, source, subscription }) {
    return {
        consumerTransportMediaId: subscription.consumerTransportMediaId,
        publicationSourceId: publication.sourceId,
        publicationTransportMediaId: publication.transportMediaId,
        sourceId: source.sourceId,
        sourceMid: source.mid,
        sourceTransportMediaId: source.transportMediaId,
        subscriptionSourceId: subscription.sourceId,
        subscriptionSourceTransportMediaId: subscription.sourceTransportMediaId
    };
}

// MID, negotiated direction, msid stream and track state of the sections that
// carry the microphone and camera of one session.
function remoteSections(page, sessionId) {
    return page.evaluate((targetSessionId) => {
        const harness = globalThis.__liveHarness;
        const client = harness.client;
        const peer = client._runtime._peerSession._activePeer;
        const streamByMid = new Map();
        for (const section of (peer.remoteDescription?.sdp ?? "").split("\r\nm=").slice(1)) {
            streamByMid.set(
                section.match(/\r\na=mid:(\S+)/)?.[1],
                section.match(/\r\na=msid:(\S+) /)?.[1] ?? null
            );
        }
        const consumers = client._consumers.get(targetSessionId);
        return Object.fromEntries(
            ["audio", "camera"].map((type) => {
                const track = consumers?.[type]?.track;
                const receiver = harness.receiverOf(track);
                const transceiver =
                    receiver &&
                    peer.getTransceivers().find((candidate) => candidate.receiver === receiver);
                return [
                    type,
                    transceiver
                        ? {
                              direction: transceiver.currentDirection,
                              mid: transceiver.mid,
                              stream: streamByMid.get(transceiver.mid) ?? null,
                              track: track.readyState
                          }
                        : null
                ];
            })
        );
    }, sessionId);
}

// Odoo stops the tracks it got for a session when that session leaves.
function stopTracksOfDepartedSessions(page) {
    return page.evaluate(() => {
        const tracksBySession = new Map();
        globalThis.__liveHarness.client.addEventListener("update", ({ detail }) => {
            const { sessionId, track } = detail.payload ?? {};
            if (detail.name === "track") {
                tracksBySession.set(sessionId, [...(tracksBySession.get(sessionId) ?? []), track]);
            } else if (detail.name === "disconnect") {
                for (const delivered of tracksBySession.get(sessionId) ?? []) {
                    delivered.stop();
                }
            }
        });
    });
}

function remoteTransceiverCount(page) {
    return page.evaluate(
        () =>
            globalThis.__liveHarness.client._runtime._peerSession._activePeer.getTransceivers()
                .length
    );
}

function inboundStreams(page, mid) {
    return page.evaluate(async (targetMid) => {
        const peer = globalThis.__liveHarness.client._runtime._peerSession._activePeer;
        const transceiver = peer.getTransceivers().find((candidate) => candidate.mid === targetMid);
        const stats = (await transceiver?.receiver.getStats()) ?? new Map();
        return [...stats.values()]
            .filter((report) => report.type === "inbound-rtp")
            .map(({ packetsReceived = 0, ssrc }) => ({ packetsReceived, ssrc }));
    }, mid);
}

async function expectCameraTrackUpdate(page, sessionId, active) {
    await expectTrackUpdate(page, sessionId, "camera", active, "video");
}

async function expectTrackUpdate(page, sessionId, type, active, kind) {
    await expect
        .poll(async () => latestTrackUpdate(page, sessionId, type))
        .toMatchObject(trackUpdateExpectation(sessionId, type, active, kind));
}

function cameraTrackUpdateExpectation(sessionId, active) {
    return trackUpdateExpectation(sessionId, "camera", active, "video");
}

function trackUpdateExpectation(sessionId, type, active, kind) {
    return {
        name: "track",
        payload: {
            active,
            sessionId,
            track: {
                enabled: true,
                id: expect.any(String),
                kind,
                readyState: "live"
            },
            type
        }
    };
}

function pixelDistance(left, right) {
    return Math.hypot(left.red - right.red, left.green - right.green, left.blue - right.blue);
}

function parseVideoCodecAnswer(sdp) {
    const lines = sdp.split(/\r?\n/);
    const audioRepairAttributes = [];
    const genericNackPayloadTypes = new Set();
    const h264Variants = new Set();
    const h264PayloadTypes = new Set();
    const fmtpByPayloadType = new Map();
    const hasSendRidHi = lines.some((line) => /^a=rid:hi send(?: |$)/.test(line));
    const hasSendRidLo = lines.some((line) => /^a=rid:lo send(?: |$)/.test(line));
    const hasSendSimulcastLoMidHi = lines.some((line) => /^a=simulcast:send lo;mid;hi$/.test(line));
    const rtxAssociations = new Map();
    const rtxPayloadTypes = new Set();
    const videoCodecPayloadTypes = new Set();
    const videoPayloadTypes = new Map();
    const vp8PayloadTypes = new Set();
    const vp9PayloadTypes = new Set();
    const vp9Profiles = new Set();
    let currentMediaKind = null;
    let hasRepairedRidExtension = false;

    for (const line of lines) {
        const mediaDescriptionMatch = /^m=([^ ]+)/.exec(line);
        if (mediaDescriptionMatch) {
            [, currentMediaKind] = mediaDescriptionMatch;
            continue;
        }
        const repairedRidExtension =
            line.startsWith("a=extmap:") && line.includes(` ${REPAIRED_RID_EXTENSION}`);
        if (currentMediaKind === "audio") {
            const fmtpMatch = /^a=fmtp:\d+ (.+)$/.exec(line);
            if (
                /^a=rtpmap:\d+ rtx\//i.test(line) ||
                /^a=rtcp-fb:(?:\d+|\*) nack$/.test(line) ||
                repairedRidExtension ||
                (fmtpMatch && parseFmtpParameters(fmtpMatch[1]).apt)
            ) {
                audioRepairAttributes.push(line);
            }
            continue;
        }
        if (currentMediaKind !== "video") {
            continue;
        }
        if (repairedRidExtension) {
            hasRepairedRidExtension = true;
        }
        const genericNackMatch = /^a=rtcp-fb:(\d+|\*) nack$/.exec(line);
        if (genericNackMatch) {
            genericNackPayloadTypes.add(genericNackMatch[1]);
            continue;
        }
        const rtpmapMatch = /^a=rtpmap:(\d+) ([^/]+)\/\d+/.exec(line);
        if (rtpmapMatch) {
            const [, payloadType, codecName] = rtpmapMatch;
            videoPayloadTypes.set(payloadType, codecName);
            if (codecName === "rtx") {
                rtxPayloadTypes.add(payloadType);
            } else {
                videoCodecPayloadTypes.add(payloadType);
            }
            if (codecName === "H264") {
                h264PayloadTypes.add(payloadType);
            } else if (codecName === "VP8") {
                vp8PayloadTypes.add(payloadType);
            } else if (codecName === "VP9") {
                vp9PayloadTypes.add(payloadType);
            }
            continue;
        }
        const fmtpMatch = /^a=fmtp:(\d+) (.+)$/.exec(line);
        if (!fmtpMatch) {
            continue;
        }
        const [, payloadType, formatParams] = fmtpMatch;
        fmtpByPayloadType.set(payloadType, parseFmtpParameters(formatParams));
    }

    for (const [payloadType, codecName] of videoPayloadTypes) {
        const params = fmtpByPayloadType.get(payloadType);
        if (!params) {
            continue;
        }
        if (codecName === "H264") {
            h264Variants.add(
                `packetization-mode=${params["packetization-mode"]};profile-level-id=${params["profile-level-id"]}`
            );
            continue;
        }
        if (codecName === "VP9" && params["profile-id"]) {
            vp9Profiles.add(params["profile-id"]);
        }
    }

    for (const [payloadType, params] of fmtpByPayloadType) {
        const codecName = videoPayloadTypes.get(payloadType);
        if (codecName === "rtx") {
            if (params.apt) {
                rtxAssociations.set(payloadType, params.apt);
            }
        }
    }

    return {
        audioRepairAttributes,
        genericNackPayloadTypes,
        hasRepairedRidExtension,
        hasSendRidHi,
        hasSendRidLo,
        hasSendSimulcastLoMidHi,
        h264PayloadTypes,
        h264Variants,
        rtxAssociations,
        rtxPayloadTypes,
        videoCodecPayloadTypes,
        vp8PayloadTypes,
        vp9PayloadTypes,
        vp9Profiles
    };
}

function parseFmtpParameters(formatParams) {
    return Object.fromEntries(
        formatParams
            .split(";")
            .map((entry) => entry.trim())
            .filter(Boolean)
            .map((entry) => {
                const [key, value] = entry.split("=");
                return [key, value];
            })
    );
}

test("middle camera RID delivers half-resolution decoded video", async ({
    browserName,
    context
}) => {
    test.setTimeout(60_000);
    const maxVideoBitrate = 4_000_000;
    const middleBitrate = 800_000;
    const server = await spawnLiveServer({
        bindPort: browserName === "firefox" ? 18088 : 18087,
        rtcMinPort: browserName === "firefox" ? 28392 : 28360,
        rtcMaxPort: browserName === "firefox" ? 28423 : 28391,
        maxBitrateOut: middleBitrate,
        maxVideoBitrate
    });
    let diagnostics;
    let frame;
    try {
        const channelUuid = await createChannel({
            authKey: server.authKey,
            httpBaseUrl: server.httpBaseUrl
        });
        const publisher = await createPeerPage(context);
        const receiver = await createPeerPage(context);
        const participant = await createPeerPage(context);
        for (const [page, sessionId] of [
            [publisher, 41],
            [receiver, 42],
            [participant, 43]
        ]) {
            await connectPeer(page, {
                channelUuid,
                jwt: createConnectToken(channelUuid, sessionId),
                url: server.wsUrl
            });
            await expect.poll(async () => (await peerSnapshot(page)).state).toBe("connected");
        }
        await publishSyntheticCamera(publisher, "middle-camera", {
            width: 1280,
            height: 720,
            frameRate: 30,
            movingPattern: true
        });
        await setStreamDownload(receiver, 41, "camera", true, "pinned");
        await expect
            .poll(
                async () => {
                    diagnostics = await streamDiagnostics({
                        consumerSessionId: 42,
                        httpBaseUrl: server.httpBaseUrl,
                        producerSessionId: 41,
                        roomId: channelUuid,
                        streamType: "camera"
                    });
                    const selection = diagnostics.subscription?.selection;
                    const middle = diagnostics.source?.encodings.find(
                        (encoding) => encoding.rid === "mid"
                    );
                    return (
                        diagnostics.subscription?.state === "active" &&
                        selection?.selectedRid === "mid" &&
                        selection.latestReceiverBandwidthEstimateBps >= middleBitrate &&
                        selection.latestReceiverBandwidthEstimateBps < maxVideoBitrate &&
                        Number.isFinite(middle?.lastPacketAgeMs) &&
                        middle.lastPacketAgeMs < 1_000
                    );
                },
                { intervals: [20, 50, 100], timeout: 25_000 }
            )
            .toBeTruthy();
        // A selected RID can still await its strict gate. Decoded dimensions
        // prove that forwarding has left the incumbent or bootstrap encoding.
        await expect
            .poll(
                async () => {
                    frame = await waitForDecodedRemoteVideoFrame(receiver, 41, "camera");
                    return { width: frame.width, height: frame.height };
                },
                { intervals: [20, 50, 100], timeout: 15_000 }
            )
            .toEqual({ width: 640, height: 360 });
    } finally {
        await test.info().attach("middle-camera-diagnostics", {
            body: JSON.stringify({ diagnostics, frame }),
            contentType: "application/json"
        });
        await server.stop();
    }
});

test("default layouts restore the initial camera and screen priority", async ({
    browserName,
    context
}) => {
    test.setTimeout(60_000);
    const server = await spawnLiveServer({
        bindPort: browserName === "firefox" ? 18094 : 18093,
        rtcMinPort: browserName === "firefox" ? 28616 : 28584,
        rtcMaxPort: browserName === "firefox" ? 28647 : 28615
    });
    try {
        const channelUuid = await createChannel({
            authKey: server.authKey,
            httpBaseUrl: server.httpBaseUrl
        });
        const publisher = await createPeerPage(context);
        const receiver = await createPeerPage(context);
        for (const [page, sessionId] of [
            [publisher, 41],
            [receiver, 42]
        ]) {
            await connectPeer(page, {
                channelUuid,
                jwt: createConnectToken(channelUuid, sessionId),
                url: server.wsUrl
            });
            await expect.poll(async () => (await peerSnapshot(page)).state).toBe("connected");
        }
        await publishSyntheticCamera(publisher, "default-camera");
        await publishSyntheticScreen(publisher, "default-screen");
        const layoutRole = async (streamType) =>
            (
                await streamDiagnostics({
                    consumerSessionId: 42,
                    httpBaseUrl: server.httpBaseUrl,
                    producerSessionId: 41,
                    roomId: channelUuid,
                    streamType
                })
            ).subscription?.layoutRole;

        for (const [streamType, override, defaultRole] of [
            ["camera", "pinned", "visible_thumbnail"],
            ["screen", "hidden", "readable_detail"]
        ]) {
            await setStreamLayout(receiver, 41, streamType, override);
            await expect.poll(() => layoutRole(streamType)).toBe(override);
            await setStreamLayout(receiver, 41, streamType, "default");
            await expect.poll(() => layoutRole(streamType)).toBe(defaultRole);
        }
    } finally {
        await server.stop();
    }
});

test("startup pressure holds the thumbnail through the soft pause dwell", async ({
    browserName,
    context
}) => {
    test.setTimeout(60_000);
    // At this cap lo and mid both cost 150 kbps. Three camera floors
    // exceed the 400 kbps probe target and create receiver pressure.
    const maxVideoBitrate = 200_000;
    const server = await spawnLiveServer({
        bindPort: browserName === "firefox" ? 18086 : 18085,
        rtcMinPort: browserName === "firefox" ? 28328 : 28296,
        rtcMaxPort: browserName === "firefox" ? 28359 : 28327,
        maxBitrateOut: maxVideoBitrate,
        maxVideoBitrate
    });
    try {
        const channelUuid = await createChannel({
            authKey: server.authKey,
            httpBaseUrl: server.httpBaseUrl
        });
        const pinned = await createPeerPage(context);
        const receiver = await createPeerPage(context);
        const firstThumbnail = await createPeerPage(context);
        const thumbnail = await createPeerPage(context);
        const connect = async (page, sessionId) => {
            await connectPeer(page, {
                channelUuid,
                jwt: createConnectToken(channelUuid, sessionId),
                url: server.wsUrl
            });
            await expect.poll(async () => (await peerSnapshot(page)).state).toBe("connected");
        };
        const diagnostics = (producerSessionId) =>
            streamDiagnostics({
                consumerSessionId: 42,
                httpBaseUrl: server.httpBaseUrl,
                producerSessionId,
                roomId: channelUuid,
                streamType: "camera"
            });
        await connect(pinned, 41);
        await connect(receiver, 42);
        await connect(firstThumbnail, 44);
        await connect(thumbnail, 43);
        // Grace belongs to the receiver, so the first thumbnail can exhaust it
        // while the second publisher negotiates. Disable automatic downloads
        // until both publications are ready.
        // Committed publication order breaks ties between thumbnail priorities.
        for (const [page, sessionId, label] of [
            [firstThumbnail, 44, "startup-first-thumbnail"],
            [thumbnail, 43, "startup-thumbnail"]
        ]) {
            await setStreamDownload(receiver, sessionId, "camera", false, "visible_thumbnail");
            await publishSyntheticCamera(page, label);
            await expect
                .poll(async () => {
                    const sample = await diagnostics(sessionId);
                    return (
                        sample.publication?.active &&
                        sample.source?.currentIncomingBitrateBps > 0 &&
                        sample.subscription?.selection?.active === false
                    );
                })
                .toBeTruthy();
        }
        // Chromium needs the middle-RID test's larger canvas to emit all three
        // layers. Motion keeps throughput high enough to sustain the test band.
        await publishSyntheticCamera(pinned, "startup-pinned", {
            width: browserName === "chromium" ? 1280 : 480,
            height: browserName === "chromium" ? 720 : 270,
            frameRate: 30,
            movingPattern: true
        });
        await setStreamDownload(receiver, 41, "camera", true, "pinned");
        // Selection can precede forwarding through the packet gate. Decode the
        // pinned stream before adding pressure to its startup.
        await expectCameraTrackUpdate(receiver, 41, true);
        if (browserName === "chromium") {
            await waitForDecodedRemoteVideoFrame(receiver, 41, "camera");
        }
        // Establish high quality before adding pressure so recovery timing cannot
        // consume the thumbnail's grace before an over-budget sample is visible.
        let initial;
        try {
            await expect
                .poll(
                    async () => {
                        initial = await diagnostics(41);
                        const selection = initial.subscription?.selection;
                        const high = initial.source?.encodings.find(
                            (encoding) => encoding.rid === "hi"
                        );
                        return (
                            initial.source?.currentIncomingBitrateBps > 0 &&
                            initial.subscription?.state === "active" &&
                            initial.transport?.videoSoftPauseRemainingMs === undefined &&
                            selection?.latestReceiverBandwidthEstimateBps >= maxVideoBitrate &&
                            selection.selectedRid === "hi" &&
                            Number.isFinite(high?.lastPacketAgeMs) &&
                            high.lastPacketAgeMs < 1_000
                        );
                    },
                    { intervals: [20, 50, 100], timeout: 15_000 }
                )
                .toBeTruthy();
        } finally {
            await test.info().attach("initial-camera-diagnostics", {
                body: JSON.stringify(initial),
                contentType: "application/json"
            });
        }
        // Two thumbnail floors push aggregate demand above the probe target.
        let grace = null;
        try {
            await Promise.all([
                expect
                    .poll(
                        async () => {
                            grace = await diagnostics(43);
                            const selection = grace.subscription?.selection;
                            return (
                                selection &&
                                selection.selectedVideoBitrateBps >
                                    selection.selectedVideoBudgetBps &&
                                selection.selectedVideoBudgetBps < 3 * 150_000 &&
                                grace.subscription.state === "active" &&
                                grace.transport?.videoSoftPauseRemainingMs > 0
                            );
                        },
                        { intervals: [10, 20, 50], timeout: 15_000 }
                    )
                    .toBeTruthy(),
                receiver.evaluate(() => {
                    for (const sessionId of [44, 43]) {
                        globalThis.__liveHarness.client.updateDownload(sessionId, {
                            camera: true,
                            cameraLayout: "visible_thumbnail"
                        });
                    }
                })
            ]);
            expect(grace.subscription.selection.selectedVideoBudgetBps).toBeLessThan(3 * 150_000);
        } finally {
            await test.info().attach("soft-pause-grace", {
                body: JSON.stringify(grace),
                contentType: "application/json"
            });
        }
        try {
            // BWE recovery can restart grace, while a further drop can pause even
            // the pinned camera. The browser contract ends at the thumbnail pause.
            await expect
                .poll(async () => (await diagnostics(43)).subscription, { timeout: 15_000 })
                .toMatchObject({
                    state: "inactive",
                    selection: { policyPauseReason: "budget_pressure" }
                });
        } finally {
            await test.info().attach("final-camera-diagnostics", {
                body: JSON.stringify(await diagnostics(41)),
                contentType: "application/json"
            });
        }
    } finally {
        await server.stop();
    }
});
