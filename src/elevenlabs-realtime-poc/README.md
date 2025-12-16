# ElevenLabs MCP Server with Real-Time Transcript Streaming

This proof-of-concept demonstrates how to stream conversation transcripts in real-time using MCP's notification system.

## Overview

The standard ElevenLabs MCP server returns transcripts only after a conversation ends. This POC shows how to **stream transcript lines in real-time** as the conversation happens.

### How It Works

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   MCP Client    │     │   MCP Server    │     │  ElevenLabs API │
│  (Claude, etc)  │     │                 │     │                 │
└────────┬────────┘     └────────┬────────┘     └────────┬────────┘
         │                       │                       │
         │  call_tool(start_    │                       │
         │  realtime_conversation)                      │
         │──────────────────────>│                       │
         │                       │  Start conversation   │
         │                       │──────────────────────>│
         │                       │                       │
         │  notification:        │<──── user_transcript  │
         │  [USER]: Hello!       │                       │
         │<──────────────────────│                       │
         │                       │                       │
         │  notification:        │<──── agent_response   │
         │  [AGENT]: Hi there!   │                       │
         │<──────────────────────│                       │
         │                       │                       │
         │  notification:        │<──── user_transcript  │
         │  [USER]: How are you? │                       │
         │<──────────────────────│                       │
         │                       │                       │
         │       ... continues streaming ...             │
         │                       │                       │
         │  tool_result:         │                       │
         │  Final transcript     │                       │
         │<──────────────────────│                       │
```

## Key Concepts

### MCP Notification Mechanisms

MCP provides several ways to push real-time data to clients:

| Method | Python API | Use Case |
|--------|-----------|----------|
| **Logging** | `ctx.info()`, `ctx.debug()` | Text messages, transcript lines |
| **Progress** | `ctx.report_progress(progress, total)` | Progress updates with counts |
| **Resources** | `session.send_resource_updated(uri)` | Notify of resource changes |

### Transport Requirements

For real-time streaming to work, you need the right transport:

| Transport | Streaming | Recommendation |
|-----------|-----------|----------------|
| `stdio` | Limited | Works but notifications may buffer |
| `SSE` | Yes | Good for web clients |
| `Streamable HTTP` | Yes | **Recommended** for production |

## Installation

```bash
# Clone and navigate to the POC directory
cd src/elevenlabs-realtime-poc

# Install dependencies
pip install -e .

# Or with uv
uv pip install -e .
```

## Configuration

Set your ElevenLabs API key:

```bash
export ELEVENLABS_API_KEY="your-api-key-here"
```

## Usage

### Option 1: Stdio Transport (Simple)

```bash
python server.py
```

Configure in Claude Desktop (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "elevenlabs-realtime": {
      "command": "python",
      "args": ["/path/to/server.py"],
      "env": {
        "ELEVENLABS_API_KEY": "your-api-key"
      }
    }
  }
}
```

### Option 2: HTTP Transport (Better Streaming)

```bash
python server_http.py
```

This starts an HTTP server with SSE support on port 8000.

## Available Tools

### `start_realtime_conversation`

Start a conversation with real-time transcript streaming.

**Parameters:**
- `agent_id` (required): ElevenLabs agent ID
- `initial_message` (optional): First message to send
- `max_duration_seconds` (optional): Maximum duration (default: 300)

**Real-time notifications sent:**
- `[STARTING]: Initializing conversation...`
- `[USER]: <transcript of user speech>`
- `[AGENT]: <agent response>`
- `[AGENT CORRECTION]: <corrected response>`
- `[SESSION ENDED]: Conversation complete`

### `start_text_conversation`

Text-only conversation (no audio required).

**Parameters:**
- `agent_id` (required): ElevenLabs agent ID
- `messages` (required): List of messages to send
- `response_wait_seconds` (optional): Wait time per response

### `list_active_conversations`

List all currently active conversations.

### `end_conversation`

End a specific conversation by ID.

## Implementation Details

### The `RealtimeTranscriptStreamer` Class

This class bridges ElevenLabs SDK callbacks to MCP notifications:

```python
class RealtimeTranscriptStreamer:
    def __init__(self, ctx: Context, conversation_id: str):
        self.ctx = ctx  # MCP Context for sending notifications
        self._loop = asyncio.get_event_loop()

    def on_user_transcript(self, text: str) -> None:
        # Called synchronously by ElevenLabs SDK
        # We run the async notification in the event loop
        self._run_async(self.ctx.info(f"[USER]: {text}"))

    def on_agent_response(self, text: str) -> None:
        self._run_async(self.ctx.info(f"[AGENT]: {text}"))
```

### Handling Sync Callbacks in Async Context

ElevenLabs SDK uses synchronous callbacks, but MCP notifications are async:

```python
def _run_async(self, coro):
    """Run async coroutine from sync callback context."""
    asyncio.run_coroutine_threadsafe(coro, self._loop)
```

### Context Injection

The `Context` object is automatically injected by FastMCP:

```python
@mcp.tool()
async def start_realtime_conversation(
    agent_id: str,
    ctx: Context,  # Automatically injected
) -> str:
    await ctx.info("This is streamed to the client!")
```

## Client Integration

### Receiving Notifications

MCP clients receive notifications as separate messages:

```python
# Conceptual client-side handling
async def on_notification(notification):
    if notification.method == "notifications/message":
        # This is a logging notification
        level = notification.params.level
        data = notification.params.data
        print(f"[{level}] {data}")

    elif notification.method == "notifications/progress":
        progress = notification.params.progress
        print(f"Progress: {progress}")
```

### Claude Desktop Integration

When using Claude Desktop, logging notifications appear in the conversation as the tool runs. This provides real-time feedback to users.

## Limitations

1. **Audio Requirements**: The `start_realtime_conversation` tool requires microphone/speaker access on the host machine.

2. **Transport Dependency**: Real-time streaming works best with SSE or Streamable HTTP transport. Stdio may buffer notifications.

3. **Client Support**: The client must handle MCP notifications. Not all clients display notifications during tool execution.

4. **Single Session**: Each conversation tool call blocks until completion. For multiple concurrent conversations, use the HTTP server.

## Comparison with Original ElevenLabs MCP

| Feature | Original | This POC |
|---------|----------|----------|
| Transcript delivery | End of conversation | Real-time |
| Notification usage | None | Logging + Progress |
| Transport | Stdio only | Stdio + HTTP/SSE |
| Concurrent conversations | No | Yes (HTTP mode) |

## Next Steps

To integrate this into the official ElevenLabs MCP server:

1. Add `Context` parameter to conversation-related tools
2. Create the `RealtimeTranscriptStreamer` class
3. Hook streamer callbacks to ElevenLabs conversation events
4. Update documentation for real-time streaming
5. Consider adding HTTP transport option

## References

- [MCP Specification - Logging](https://modelcontextprotocol.io/specification/2025-03-26/server/utilities/logging)
- [Python MCP SDK](https://github.com/modelcontextprotocol/python-sdk)
- [ElevenLabs Python SDK](https://github.com/elevenlabs/elevenlabs-python)
- [ElevenLabs MCP Server](https://github.com/elevenlabs/elevenlabs-mcp)
