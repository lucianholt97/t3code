import { TrimmedNonEmptyString } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  RELAY_AGENT_NOTIFICATION_BODY_MAX_LENGTH,
  RELAY_AGENT_NOTIFICATION_TITLE_MAX_LENGTH,
} from "@t3tools/contracts/relay";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as AgentNotifications from "../../../relay/AgentNotifications.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    AgentNotifications.AgentNotifications,
  ],
};

const SendPushNotificationTool = Tool.make("send_push_notification", {
  ...shared,
  description:
    "Push a message to the user's phone via T3 Connect, now or at `sendAt`. Only when the user asked to be notified or reminded. They already get alerts when a turn ends or needs them. For work to run later, or a repeating reminder, use `schedule_task`. Tapping it opens this thread. No secrets.",
  parameters: Schema.Struct({
    message: TrimmedNonEmptyString.check(
      Schema.isMaxLength(RELAY_AGENT_NOTIFICATION_BODY_MAX_LENGTH),
    ).annotate({ description: "Plain text. Lead with the point." }),
    title: Schema.optional(
      TrimmedNonEmptyString.check(
        Schema.isMaxLength(RELAY_AGENT_NOTIFICATION_TITLE_MAX_LENGTH),
      ).annotate({ description: "Default: this thread's title." }),
    ),
    sendAt: Schema.optional(
      Schema.String.annotate({
        description:
          "ISO 8601 with offset, e.g. 2026-03-01T09:00:00+01:00. Check the current time first. Omit to send now.",
      }),
    ),
  }),
  success: Schema.Union([
    Schema.Struct({ status: Schema.Literal("sent"), phones: Schema.Number }),
    Schema.Struct({
      status: Schema.Literal("scheduled"),
      notificationId: Schema.String,
      sendAt: Schema.String,
    }),
  ]),
})
  .annotate(Tool.Title, "Send a push notification")
  .annotate(Tool.Destructive, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const ListPushNotificationsTool = Tool.make("list_push_notifications", {
  ...shared,
  description: "List this thread's scheduled push notifications that are not sent yet.",
  success: Schema.Struct({
    notifications: Schema.Array(
      Schema.Struct({
        notificationId: Schema.String,
        title: Schema.String,
        message: Schema.String,
        sendAt: Schema.String,
      }),
    ),
  }),
})
  .annotate(Tool.Title, "List scheduled push notifications")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const CancelPushNotificationTool = Tool.make("cancel_push_notification", {
  ...shared,
  description: "Cancel one of this thread's scheduled push notifications.",
  parameters: Schema.Struct({ notificationId: TrimmedNonEmptyString }),
  success: Schema.Struct({ status: Schema.Literal("cancelled"), notificationId: Schema.String }),
})
  .annotate(Tool.Title, "Cancel a push notification")
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const NotificationToolkit = Toolkit.make(
  SendPushNotificationTool,
  ListPushNotificationsTool,
  CancelPushNotificationTool,
);
