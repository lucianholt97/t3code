import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  RELAY_AGENT_NOTIFICATION_TITLE_MAX_LENGTH,
  type RelayAgentNotification,
  type RelayAgentNotificationProofPayload,
} from "@t3tools/contracts/relay";
import { normalizeRelayIssuer, RELAY_AGENT_NOTIFICATION_TYP } from "@t3tools/shared/relayJwt";
import { withRelayClientTracing } from "@t3tools/shared/relayTracing";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import {
  readAgentActivityPublishingActive,
  readRelayConnection,
  RELAY_ISSUER_SECRET,
} from "../cloud/config.ts";
import { EnvironmentSigningKey } from "../cloud/environmentKeys.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { makeRelayEnvironmentClient } from "./relayEnvironmentClient.ts";

/** A message this late, after the machine slept or was offline, no longer helps. */
const MAX_LATENESS_MS = 24 * 60 * 60 * 1_000;
const MAX_AHEAD_DAYS = 365;
const RETRY_MS = 60_000;

const MESSAGES = {
  not_connected:
    "This machine cannot reach the user's phones. The user signs in to T3 Connect and turns on Publish agent activity under Settings → Sharing & access on this machine.",
  no_devices:
    "No phone takes notifications from this machine. The user signs in to T3 Connect in the mobile app and turns on notifications there.",
  unsupported: "The connected T3 Connect relay does not support agent notifications yet.",
  rate_limited: "Too many notifications in the last minute. Send fewer, or wait a minute.",
  unavailable: "T3 Connect could not take the notification. Try again later.",
  not_in_window: `sendAt must be in the future and at most ${MAX_AHEAD_DAYS} days ahead.`,
  not_found: "This thread has no scheduled notification with that id. It may have been sent.",
  storage: "The scheduled notifications could not be read or saved.",
} as const;

export class AgentNotificationError extends Schema.TaggedError<AgentNotificationError>()(
  "AgentNotificationError",
  {
    reason: Schema.Literals([
      "not_connected",
      "no_devices",
      "unsupported",
      "rate_limited",
      "unavailable",
      "not_in_window",
      "not_found",
      "storage",
    ]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return MESSAGES[this.reason];
  }
}

interface NotificationDraft {
  readonly threadId: ThreadId;
  /** The thread's title when left out. */
  readonly title?: string | undefined;
  readonly body: string;
}

export interface ScheduledNotification extends RelayAgentNotification {
  readonly threadId: ThreadId;
  readonly sendAt: string;
}

/** Messages an agent sends to its user's phones through T3 Connect, now or at a set time. */
export class AgentNotifications extends Context.Service<
  AgentNotifications,
  {
    /** Returns how many phones the relay sends it to. */
    readonly send: (draft: NotificationDraft) => Effect.Effect<number, AgentNotificationError>;
    readonly schedule: (
      draft: NotificationDraft & { readonly sendAt: DateTime.Utc },
    ) => Effect.Effect<ScheduledNotification, AgentNotificationError>;
    readonly list: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<ScheduledNotification>, AgentNotificationError>;
    readonly cancel: (input: {
      readonly threadId: ThreadId;
      readonly notificationId: string;
    }) => Effect.Effect<void, AgentNotificationError>;
  }
>()("t3/relay/AgentNotifications") {}

const failWith =
  (reason: AgentNotificationError["reason"]) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.mapError(effect, (cause) => new AgentNotificationError({ reason, cause }));

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const signingKey = yield* EnvironmentSigningKey;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const httpClient = yield* HttpClient.HttpClient;
  const random = yield* SecureRandom.SecureRandom;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const scheduler = yield* Scheduler.Scheduler;
  const due = DueHint.make();
  // A cancel that succeeds must mean the message stays unsent.
  const deliveryLock = yield* Semaphore.make(1);

  const readConnection = Effect.gen(function* () {
    if (!(yield* readAgentActivityPublishingActive(secrets))) return null;
    const connection = yield* readRelayConnection.pipe(
      Effect.provideService(ServerSecretStore.ServerSecretStore, secrets),
    );
    if (connection === null) return null;
    const issuer = Option.getOrUndefined(yield* secrets.get(RELAY_ISSUER_SECRET));
    return {
      ...connection,
      issuer: issuer?.length ? new TextDecoder().decode(issuer) : connection.url,
    };
  }).pipe(
    failWith("not_connected"),
    Effect.filterOrFail(
      (connection) => connection !== null,
      () => new AgentNotificationError({ reason: "not_connected" }),
    ),
  );

  const makeNotification = Effect.fnUntraced(function* (draft: NotificationDraft) {
    const title =
      draft.title ??
      (yield* threads.getThreadShell(draft.threadId).pipe(failWith("storage")))?.title.trim();
    return {
      notificationId: yield* random.uuidV4(),
      title: title?.slice(0, RELAY_AGENT_NOTIFICATION_TITLE_MAX_LENGTH).trim() || "T3 Code",
      body: draft.body,
    } satisfies RelayAgentNotification;
  });

  const deliver = Effect.fn("AgentNotifications.deliver")(function* (
    threadId: ThreadId,
    notification: RelayAgentNotification,
  ) {
    const connection = yield* readConnection;
    const environmentId = yield* environment.getEnvironmentId;
    const now = yield* DateTime.now;
    const issuedAt = Math.floor(now.epochMilliseconds / 1_000);
    const proof = yield* signingKey
      .sign({
        typ: RELAY_AGENT_NOTIFICATION_TYP,
        payload: {
          iss: `t3-env:${environmentId}`,
          aud: normalizeRelayIssuer(connection.issuer),
          sub: environmentId,
          jti: yield* random.uuidV4(),
          iat: issuedAt,
          exp: issuedAt + 300,
          environmentId,
          threadId,
          notification,
        } satisfies RelayAgentNotificationProofPayload,
      })
      .pipe(failWith("unavailable"));
    const relay = yield* makeRelayEnvironmentClient(connection).pipe(
      Effect.provideService(HttpClient.HttpClient, httpClient),
    );
    const { deliveries } = yield* relay.server
      .sendAgentNotification({
        params: { environmentId, threadId },
        payload: { notification, proof },
      })
      .pipe(
        Effect.timeout("10 seconds"),
        withRelayClientTracing,
        Effect.mapError(
          (cause) =>
            new AgentNotificationError({
              reason:
                cause._tag === "RelayAgentActivityPublishRateLimitedError"
                  ? "rate_limited"
                  : cause._tag === "RelayAuthInvalidError"
                    ? "not_connected"
                    : cause._tag === "HttpClientError" && cause.response?.status === 404
                      ? "unsupported"
                      : "unavailable",
              cause,
            }),
        ),
      );
    const reached = deliveries.filter((delivery) => delivery.ok).length;
    if (reached === 0) return yield* new AgentNotificationError({ reason: "no_devices" });
    return reached;
  });

  const selectScheduled = sql<ScheduledNotification>`
    SELECT notification_id AS "notificationId", thread_id AS "threadId", title, body,
      send_at AS "sendAt"
    FROM scheduled_notifications
    ORDER BY send_at, notification_id
  `;
  const remove = (notificationId: string) =>
    sql`DELETE FROM scheduled_notifications WHERE notification_id = ${notificationId}`;

  const sendScheduled = Effect.fn("AgentNotifications.sendScheduled")(function* ({
    threadId,
    sendAt,
    ...notification
  }: ScheduledNotification) {
    const stored = yield* sql`
      SELECT 1 FROM scheduled_notifications WHERE notification_id = ${notification.notificationId}
    `;
    if (stored.length === 0) return;
    const late = (yield* Clock.currentTimeMillis) - Date.parse(sendAt) > MAX_LATENESS_MS;
    const thread = yield* threads.getThreadShell(threadId);
    if (!late && thread !== null && thread.deletedAt === null) {
      // The id stays the same across attempts, so a phone that already alerted ignores the next.
      yield* deliver(threadId, notification).pipe(
        Effect.catchIf(
          (error) => error.reason === "no_devices",
          (error) => Effect.logWarning(error.message, { threadId }),
        ),
      );
    }
    yield* remove(notification.notificationId);
  }, deliveryLock.withPermits(1));

  const sendDue = Effect.fn("AgentNotifications.sendDue")(function* () {
    const nowMs = yield* Clock.currentTimeMillis;
    if (yield* due.isIdle(nowMs)) return;
    const version = yield* due.version;
    const scheduled = yield* selectScheduled;
    const dueNow = scheduled.filter(({ sendAt }) => Date.parse(sendAt) <= nowMs);
    const next = scheduled[dueNow.length];
    let nextDueAtMs = next === undefined ? Infinity : Date.parse(next.sendAt);
    for (const notification of dueNow) {
      yield* sendScheduled(notification).pipe(
        Effect.catch((cause) =>
          Effect.logWarning("A scheduled notification was not sent; retrying", {
            threadId: notification.threadId,
            cause,
          }).pipe(
            Effect.andThen(
              Effect.sync(() => {
                nextDueAtMs = Math.min(nextDueAtMs, nowMs + RETRY_MS);
              }),
            ),
          ),
        ),
      );
    }
    yield* due.record(version, nextDueAtMs, nowMs);
  });
  yield* scheduler.register("agent-notifications", sendDue());

  return AgentNotifications.of({
    send: Effect.fn("AgentNotifications.send")(function* (draft) {
      return yield* deliver(draft.threadId, yield* makeNotification(draft));
    }),
    schedule: Effect.fn("AgentNotifications.schedule")(function* (draft) {
      const now = yield* DateTime.now;
      if (
        DateTime.isLessThanOrEqualTo(draft.sendAt, now) ||
        DateTime.isGreaterThan(draft.sendAt, DateTime.add(now, { days: MAX_AHEAD_DAYS }))
      ) {
        return yield* new AgentNotificationError({ reason: "not_in_window" });
      }
      yield* readConnection;
      const scheduled = {
        ...(yield* makeNotification(draft)),
        threadId: draft.threadId,
        sendAt: DateTime.formatIso(draft.sendAt),
      } satisfies ScheduledNotification;
      yield* sql`
        INSERT INTO scheduled_notifications (notification_id, thread_id, title, body, send_at)
        VALUES (${scheduled.notificationId}, ${scheduled.threadId}, ${scheduled.title},
          ${scheduled.body}, ${scheduled.sendAt})
      `.pipe(failWith("storage"));
      yield* due.invalidate;
      return scheduled;
    }),
    list: Effect.fn("AgentNotifications.list")(function* (threadId) {
      const scheduled = yield* selectScheduled.pipe(failWith("storage"));
      return scheduled.filter((notification) => notification.threadId === threadId);
    }),
    cancel: Effect.fn("AgentNotifications.cancel")(function* ({ threadId, notificationId }) {
      const removed = yield* sql`
        DELETE FROM scheduled_notifications
        WHERE notification_id = ${notificationId} AND thread_id = ${threadId}
        RETURNING notification_id
      `.pipe(failWith("storage"), deliveryLock.withPermits(1));
      if (removed.length === 0) return yield* new AgentNotificationError({ reason: "not_found" });
    }),
  });
});

export const layer = Layer.effect(AgentNotifications, make).pipe(Layer.provide(Scheduler.layer));
