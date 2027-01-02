import { defineConfig } from "@playwright/test";

const CHROMIUM = { browserName: "chromium" };
const FIREFOX = {
    browserName: "firefox",
    launchOptions: {
        // Firefox needs camera permission to gather loopback candidates
        // for the synthetic canvas fixtures, and fake capture devices for
        // synthetic audio, see publishSyntheticAudio.
        firefoxUserPrefs: {
            "media.navigator.permission.disabled": true,
            "media.navigator.streams.fake": true,
            "media.peerconnection.ice.loopback": true,
            "permissions.default.camera": 1
        }
    }
};
const FIREFOX_TCP = {
    ...FIREFOX,
    launchOptions: {
        ...FIREFOX.launchOptions,
        firefoxUserPrefs: {
            ...FIREFOX.launchOptions.firefoxUserPrefs,
            // Firefox before 163 uses random ports in 49152-65535 for active ICE-TCP
            // sockets and fails if such a port is in use (Mozilla bug 2099343). With
            // trickle_grace_period at 0, TCP-only connections fail immediately on that
            // bug instead of after 5000 ms, so client recovery retries with new ports.
            "media.peerconnection.ice.trickle_grace_period": 0
        }
    }
};
const clientPort = process.env.O_SFU_CLIENT_TEST_PORT ?? "4173";

export default defineConfig({
    testDir: "./playwright",
    timeout: 30_000,
    outputDir: "./output/playwright/results",
    reporter: [["list"]],
    use: {
        baseURL: `http://127.0.0.1:${clientPort}`,
        headless: true,
        screenshot: "only-on-failure",
        trace: "retain-on-failure",
        video: "retain-on-failure"
    },
    projects: [
        { name: "chromium", use: CHROMIUM },
        { name: "firefox", use: FIREFOX },
        {
            name: "chromium-tcp",
            testIgnore: "bundle.spec.js",
            use: { ...CHROMIUM, transport: "tcp" }
        },
        {
            name: "firefox-tcp",
            testIgnore: "bundle.spec.js",
            use: { ...FIREFOX_TCP, transport: "tcp" }
        }
    ],
    webServer: [
        {
            command: "node ./playwright/serve_client.mjs",
            reuseExistingServer: true,
            timeout: 10_000,
            url: `http://127.0.0.1:${clientPort}/playwright/fixtures/harness.html`
        },
        {
            // Keep RTC listeners below Linux's default ephemeral range so
            // browser and HTTP client source ports cannot take a later server's port.
            command:
                "OSFU_AUTH_KEY=u6bsUQEWrHdKIuYplirRnbBmLbrKV5PxKG7DtA71mng= OSFU_TCP_BIND_ADDRESS=127.0.0.1:28100 OSFU_HTTP_INTERFACE=127.0.0.1:18080 OSFU_ANNOUNCED_IP=127.0.0.1 OSFU_RTC_MIN_PORT=28000 OSFU_RTC_MAX_PORT=28031 cargo run --quiet --manifest-path ../../Cargo.toml -p o-sfu",
            reuseExistingServer: true,
            timeout: 360_000,
            url: "http://127.0.0.1:18080/v1/noop"
        }
    ]
});
