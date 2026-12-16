use agent_client_protocol::v1::schema::{
    Content, ContentBlock, SessionUpdate, ToolCall, ToolCallContent, ToolCallUpdate,
};

const TOOL_CONTENT_LIMIT: usize = 4 * 1024;

pub(crate) fn update(update: &mut SessionUpdate) {
    match update {
        SessionUpdate::ToolCall(call) => self::call(call),
        SessionUpdate::ToolCallUpdate(update) => self::call_update(update),
        _ => {}
    }
}

pub(crate) fn call(call: &mut ToolCall) {
    raw(
        &mut call.raw_input,
        &mut call.raw_output,
        !call.content.is_empty(),
    );
    content(&mut call.content);
}

fn call_update(update: &mut ToolCallUpdate) {
    let fields = &mut update.fields;
    let shown = fields
        .content
        .as_ref()
        .is_some_and(|items| !items.is_empty());

    raw(&mut fields.raw_input, &mut fields.raw_output, shown);
    if let Some(items) = &mut fields.content {
        content(items);
    }
}

fn raw(input: &mut Option<serde_json::Value>, output: &mut Option<serde_json::Value>, shown: bool) {
    if shown {
        *output = None;
    }
    for value in [input, output].into_iter().flatten() {
        bound(value);
    }
}

fn content(items: &mut [ToolCallContent]) {
    for item in items {
        let size = serde_json::to_vec(item).map_or(0, |bytes| bytes.len());
        if size <= TOOL_CONTENT_LIMIT {
            continue;
        }

        let note = format!("[truncated, {} KB]", size / 1024);
        let short = match &*item {
            ToolCallContent::Content(Content {
                content: ContentBlock::Text(text),
                ..
            }) => format!("{}\n{note}", head(&text.text, TOOL_CONTENT_LIMIT)),
            ToolCallContent::Diff(diff) => format!("{}: {note}", diff.path.display()),
            _ => note,
        };
        *item = short.into();
    }
}

fn bound(value: &mut serde_json::Value) {
    shorten(value);
    let json = serde_json::to_string(value).unwrap_or_default();
    if json.len() > TOOL_CONTENT_LIMIT * 4 {
        *value = format!("{}…", head(&json, TOOL_CONTENT_LIMIT)).into();
    }
}

fn shorten(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) if text.len() > TOOL_CONTENT_LIMIT => {
            let end = head(text, TOOL_CONTENT_LIMIT).len();
            text.truncate(end);
            text.push('…');
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(shorten),
        serde_json::Value::Object(fields) => fields.values_mut().for_each(shorten),
        _ => {}
    }
}

fn head(text: &str, limit: usize) -> &str {
    let mut end = limit.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }

    &text[..end]
}
