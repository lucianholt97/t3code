import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as AgentNotifications from "../../../relay/AgentNotifications.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { NotificationToolkit } from "./tools.ts";

const linkedCallers = { refused: "send notifications to this environment's user" };

const callerThreadId = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) => McpInvocationContext.requireThreadScope(scope, "This tool")),
  Effect.map((scope) => scope.thread.threadId),
);

const mapNotificationError = Effect.mapError(
  (error: AgentNotifications.AgentNotificationError) =>
    new OrchestratorMcpFailure({
      code:
        error.reason === "unavailable" || error.reason === "storage"
          ? "orchestration_error"
          : "invalid_request",
      message: error.message,
    }),
);

const HAS_OFFSET = /T.*(?:Z|[+-]\d{2}:?\d{2})$/iu;

const parseSendAt = (sendAt: string) =>
  Option.match(HAS_OFFSET.test(sendAt) ? DateTime.make(sendAt) : Option.none(), {
    onNone: () =>
      Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "sendAt needs a date, a time and an offset, such as 2026-03-01T09:00:00+01:00.",
        }),
      ),
    onSome: (parsed) => Effect.succeed(DateTime.toUtc(parsed)),
  });

export const layer = McpToolAccess.toLayer(NotificationToolkit, {
  send_push_notification: McpToolAccess.writes(
    (input) =>
      Effect.gen(function* () {
        const notifications = yield* AgentNotifications.AgentNotifications;
        const draft = {
          threadId: yield* callerThreadId,
          title: input.title,
          body: input.message,
        };
        if (input.sendAt === undefined) {
          const phones = yield* notifications.send(draft).pipe(mapNotificationError);
          return { status: "sent" as const, phones };
        }
        const { notificationId, sendAt } = yield* notifications
          .schedule({ ...draft, sendAt: yield* parseSendAt(input.sendAt) })
          .pipe(mapNotificationError);
        return { status: "scheduled" as const, notificationId, sendAt };
      }),
    { linkedCallers },
  ),
  list_push_notifications: McpToolAccess.reads(() =>
    Effect.gen(function* () {
      const notifications = yield* AgentNotifications.AgentNotifications;
      const scheduled = yield* notifications.list(yield* callerThreadId).pipe(mapNotificationError);
      return {
        notifications: scheduled.map(({ notificationId, title, body, sendAt }) => ({
          notificationId,
          title,
          message: body,
          sendAt,
        })),
      };
    }),
  ),
  cancel_push_notification: McpToolAccess.writes(
    ({ notificationId }) =>
      Effect.gen(function* () {
        const notifications = yield* AgentNotifications.AgentNotifications;
        yield* notifications
          .cancel({ threadId: yield* callerThreadId, notificationId })
          .pipe(mapNotificationError);
        return { status: "cancelled" as const, notificationId };
      }),
    { linkedCallers },
  ),
});
