import * as Schema from "effect/Schema";

export const AttachmentSchema = Schema.Struct({
  name: Schema.String,
  content: Schema.String,
  contentType: Schema.optional(Schema.String),
});

export const ThreadMessageInput = Schema.Struct({
  sender: Schema.optional(Schema.String),
  text: Schema.String,
  channel: Schema.optional(Schema.String),
  threadTs: Schema.optional(Schema.String),
  attachment: Schema.optional(AttachmentSchema),
});

export const ArtifactUploadInput = Schema.Struct({
  name: Schema.String,
  content: Schema.String,
  contentType: Schema.optional(Schema.String),
});

export const MachineRegisterInput = Schema.Struct({
  machineId: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  tier: Schema.optional(Schema.String),
  endpoint: Schema.optional(Schema.String),
  tags: Schema.optional(Schema.Array(Schema.String)),
  pairingCode: Schema.optional(Schema.String),
  offline: Schema.optional(Schema.Boolean),
});

export const MachineDispatchInput = Schema.Struct({
  label: Schema.optional(Schema.String),
  targetMachine: Schema.optional(Schema.String),
  requiredTag: Schema.optional(Schema.String),
  command: Schema.String,
  payload: Schema.optional(Schema.Unknown),
});

export const TaskSendInput = Schema.Struct({
  message: Schema.String,
  sender: Schema.optional(Schema.String),
});

export const TaskStatusInput = Schema.Struct({
  programStatus: Schema.Literals(["working", "waiting_on_you", "done", "failed"]),
  note: Schema.optional(Schema.String),
});

export const TaskChunkInput = Schema.Struct({
  stream: Schema.optional(Schema.String),
  chunk: Schema.String,
});
