import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { RelayAgentNotification } from "@t3tools/contracts/relay";
import { stableStringify } from "@t3tools/shared/relaySigning";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Schema from "effect/Schema";

export const AgentNotification = Schema.Struct({
  ...RelayAgentNotification.fields,
  environmentId: EnvironmentId,
  threadId: ThreadId,
});
export type AgentNotification = typeof AgentNotification.Type;

/** The same for every attempt at one notification on one device, and unusable by another host. */
export const agentNotificationDeliveryId = Effect.fnUntraced(function* (input: {
  readonly target: { readonly user_id: string; readonly device_id: string };
  readonly notification: AgentNotification;
}) {
  const digest = yield* Digest.Digest;
  const { environmentId, notificationId } = input.notification;
  const key = [environmentId, notificationId, input.target.user_id, input.target.device_id];
  const hash = yield* digest
    .digest(Digest.sha256, new TextEncoder().encode(stableStringify(key)))
    .pipe(Effect.orDie);
  return Hex.encode(hash);
});
