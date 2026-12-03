import gleam/json
import gleam/option.{type Option}
import roost/frame

pub fn encode(
  join_ref join_ref: Option(String),
  ref ref: Option(String),
  topic topic: String,
  event event: String,
  payload payload: json.Json,
) -> String {
  to_text(frame.Push(join_ref, ref, topic, event, frame.JsonPayload(payload)))
}

pub fn encode_reply(
  join_ref join_ref: Option(String),
  ref ref: String,
  topic topic: String,
  status status: frame.ReplyStatus,
  response response: json.Json,
) -> String {
  to_text(frame.Reply(join_ref, ref, topic, status, frame.JsonPayload(response)))
}

fn to_text(value: frame.Frame(json.Json)) -> String {
  let assert Ok(frame.TextData(text)) =
    frame.encode(value, direction: frame.ServerToClient)
  text
}
