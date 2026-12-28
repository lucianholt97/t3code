import { expect, it } from "@effect/vitest";
import { EventId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { RelayAgentNotificationRequest } from "@t3tools/contracts/relay";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import {
  PUBLISH_AGENT_ACTIVITY_SECRET,
  RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
  RELAY_URL_SECRET,
} from "../cloud/config.ts";
import * as EnvironmentKeys from "../cloud/environmentKeys.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as AgentNotifications from "./AgentNotifications.ts";

const threadId = ThreadId.make("thread-1");
const decodeRequest = Schema.decodeUnknownSync(
  Schema.fromJsonString(RelayAgentNotificationRequest),
);

const delivered = () =>
  Response.json({
    ok: true,
    deliveries: [
      {
        deviceId: "phone",
        kind: "push_notification",
        ok: true,
        queued: true,
        apnsStatus: null,
        apnsReason: null,
        apnsId: null,
      },
    ],
  });

const layerBase = McpToolkitSupport.makeMcpTestBaseLayer({ name: "agent-notifications" });

const setSecrets = (values: Readonly<Record<string, string>>) =>
  Effect.gen(function* () {
    const secrets = yield* ServerSecretStore.ServerSecretStore;
    for (const [name, value] of Object.entries(values)) {
      yield* secrets.set(name, new TextEncoder().encode(value));
    }
  });

const createThread = Effect.gen(function* () {
  const eventSink = yield* EventSink.EventSinkV2;
  yield* eventSink.write({
    events: [
      {
        id: EventId.make("seed:thread"),
        type: "thread.created",
        threadId,
        occurredAt: DateTime.makeUnsafe(0),
        payload: { ...idleThreadProjection(liveThreadShell(threadId)).thread, title: "Ship it" },
      },
    ],
  });
});

const connect = setSecrets({
  [PUBLISH_AGENT_ACTIVITY_SECRET]: "true",
  [RELAY_URL_SECRET]: "https://relay.example.test",
  [RELAY_ENVIRONMENT_CREDENTIAL_SECRET]: "credential",
});

/** The service as one server run has it, and the notifications the relay was asked to send. */
const makeServer = Effect.fnUntraced(function* (respond: () => Response) {
  const sent = yield* Queue.unbounded<RelayAgentNotificationRequest["notification"]>();
  const layer = AgentNotifications.layer.pipe(
    Layer.provide([
      EnvironmentKeys.layer,
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.gen(function* () {
            if (request.body._tag !== "Uint8Array") return yield* Effect.die("unexpected body");
            const { notification } = decodeRequest(new TextDecoder().decode(request.body.body));
            yield* Queue.offer(sent, notification);
            return HttpClientResponse.fromWeb(request, respond());
          }),
        ),
      ),
    ]),
    Layer.fresh,
  );
  return { layer, sent };
});

const at = (iso: string) => DateTime.makeUnsafe(iso);

it.effect("a scheduled message outlives a restart, is retried under one id, and is sent once", () =>
  Effect.gen(function* () {
    yield* createThread;
    yield* connect;
    let online = false;
    const { layer, sent } = yield* makeServer(() =>
      online ? delivered() : new Response(null, { status: 503 }),
    );
    const scheduled = yield* Effect.gen(function* () {
      const notifications = yield* AgentNotifications.AgentNotifications;
      const draft = { threadId, body: "Stand up", sendAt: at("1970-01-01T01:00:00Z") };
      const other = yield* notifications.schedule(draft);
      yield* notifications.cancel({ threadId, notificationId: other.notificationId });
      return yield* notifications.schedule(draft);
    }).pipe(Effect.provide(layer));

    yield* Effect.gen(function* () {
      const notifications = yield* AgentNotifications.AgentNotifications;
      expect(yield* notifications.list(threadId)).toEqual([scheduled]);
      expect(yield* notifications.list(ThreadId.make("other-thread"))).toEqual([]);

      yield* TestClock.adjust("1 hour");
      const expected = {
        notificationId: scheduled.notificationId,
        title: "Ship it",
        body: "Stand up",
      };
      expect(yield* Queue.take(sent)).toEqual(expected);
      online = true;
      yield* TestClock.adjust("2 minutes");
      expect(yield* Queue.take(sent)).toEqual(expected);
      yield* TestClock.adjust("1 hour");
      expect(yield* Queue.size(sent)).toBe(0);
      expect(yield* notifications.list(threadId)).toEqual([]);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(layerBase)),
);

it.effect("nothing is sent while activity publishing is off, and refusals say why", () =>
  Effect.gen(function* () {
    yield* createThread;
    let response = new Response(null, { status: 404 });
    const { layer, sent } = yield* makeServer(() => response);
    yield* Effect.gen(function* () {
      const notifications = yield* AgentNotifications.AgentNotifications;
      const reasonOf = Effect.fnUntraced(function* () {
        return (yield* notifications.send({ threadId, body: "Hi" }).pipe(Effect.flip)).reason;
      });

      yield* connect;
      yield* setSecrets({ [PUBLISH_AGENT_ACTIVITY_SECRET]: "false" });
      expect(yield* reasonOf()).toBe("not_connected");
      const scheduling = notifications.schedule({
        threadId,
        body: "Hi",
        sendAt: at("1970-01-01T01:00:00Z"),
      });
      expect((yield* Effect.flip(scheduling)).reason).toBe("not_connected");
      expect(yield* Queue.size(sent)).toBe(0);

      yield* connect;
      expect(yield* reasonOf()).toBe("unsupported");
      response = Response.json({ ok: true, deliveries: [] });
      expect(yield* reasonOf()).toBe("no_devices");
      response = delivered();
      expect(yield* notifications.send({ threadId, body: "Hi" })).toBe(1);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(layerBase)),
);
