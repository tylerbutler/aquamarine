import aquamarine/codec as aquamarine_codec
import gleam/dynamic/decode
import gleam/json
import gleam/option.{type Option, None, Some}
import gleam/result
import roost/frame as roost_frame

pub fn codec() -> aquamarine_codec.Codec {
  aquamarine_codec.Codec(
    decode: decode,
    encode_join: encode_join,
    encode_push: encode_push,
    encode_heartbeat: encode_heartbeat,
    matches_reply: matches_reply,
    reply_status: reply_status,
    join_event: roost_frame.join_event,
    leave_event: roost_frame.leave_event,
    reply_event: roost_frame.reply_event,
    close_event: roost_frame.close_event,
    error_event: roost_frame.error_event,
    heartbeat_topic: roost_frame.heartbeat_topic,
    topicless_events: False,
  )
}

fn decode(
  text: String,
) -> Result(aquamarine_codec.Incoming, aquamarine_codec.DecodeError) {
  case
    roost_frame.decode(
      roost_frame.TextData(text),
      direction: roost_frame.ServerToClient,
    )
  {
    Ok(roost_frame.Push(
      join_ref,
      ref,
      topic,
      event,
      roost_frame.JsonPayload(payload),
    )) ->
      Ok(aquamarine_codec.Incoming(join_ref:, ref:, topic:, event:, payload:))
    Ok(roost_frame.Reply(join_ref, ref, topic, _, _)) ->
      // Keep the original reply envelope, including server-specific fields.
      json.parse(text, decode.at([4], decode.dynamic))
      |> result.map(fn(payload) {
        aquamarine_codec.Incoming(
          join_ref:,
          ref: Some(ref),
          topic:,
          event: roost_frame.reply_event,
          payload:,
        )
      })
      |> result.map_error(fn(_) {
        aquamarine_codec.InvalidFormat("Expected a Phoenix reply payload")
      })
    Ok(roost_frame.Push(_, _, _, _, roost_frame.BinaryPayload(_)))
    | Ok(roost_frame.Broadcast(_, _, _)) ->
      Error(aquamarine_codec.InvalidFormat("Expected a Phoenix text frame"))
    Error(error) -> Error(decode_error(error))
  }
}

fn matches_reply(
  incoming: aquamarine_codec.Incoming,
  join_ref: String,
) -> Bool {
  incoming.event == roost_frame.reply_event && incoming.ref == Some(join_ref)
}

fn reply_status(incoming: aquamarine_codec.Incoming) -> Result(Nil, String) {
  case decode.run(incoming.payload, decode.at(["status"], decode.string)) {
    Ok("ok") -> Ok(Nil)
    Ok(status) ->
      incoming.payload
      |> decode.run(decode.at(["response", "reason"], decode.string))
      |> result.unwrap(status)
      |> Error
    Error(_) -> Error("error")
  }
}

fn encode_join(ref: String, topic: String, payload: json.Json) -> String {
  encode(
    join_ref: Some(ref),
    ref: Some(ref),
    topic: topic,
    event: roost_frame.join_event,
    payload: payload,
  )
}

fn encode_push(
  join_ref: String,
  ref: String,
  topic: String,
  event: String,
  payload: json.Json,
) -> String {
  encode(
    join_ref: Some(join_ref),
    ref: Some(ref),
    topic: topic,
    event: event,
    payload: payload,
  )
}

fn encode_heartbeat(ref: String) -> String {
  encode(
    join_ref: None,
    ref: Some(ref),
    topic: roost_frame.heartbeat_topic,
    event: roost_frame.heartbeat_event,
    payload: json.object([]),
  )
}

// Aquamarine's codec is text-only; JSON pushes do not need a fallible encoder.
fn encode(
  join_ref join_ref: Option(String),
  ref ref: Option(String),
  topic topic: String,
  event event: String,
  payload payload: json.Json,
) -> String {
  json.preprocessed_array([
    json.nullable(join_ref, json.string),
    json.nullable(ref, json.string),
    json.string(topic),
    json.string(event),
    payload,
  ])
  |> json.to_string
}

fn decode_error(
  error: roost_frame.DecodeError,
) -> aquamarine_codec.DecodeError {
  case error {
    roost_frame.InvalidJson(reason) -> aquamarine_codec.InvalidJson(reason)
    roost_frame.InvalidFormat(reason) -> aquamarine_codec.InvalidFormat(reason)
    roost_frame.InvalidBinary(reason) -> aquamarine_codec.InvalidFormat(reason)
  }
}
