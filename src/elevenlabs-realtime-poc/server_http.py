"""
ElevenLabs MCP Server with HTTP Streaming Transport

This version uses the Streamable HTTP transport for better real-time
streaming support compared to stdio.

The HTTP transport allows:
- True server-push notifications via Server-Sent Events (SSE)
- Multiple concurrent clients
- Web-based client integration
- Better connection management and resumability
"""

import asyncio
import os
import logging
from typing import Optional, Any
from uuid import uuid4

from starlette.applications import Starlette
from starlette.routing import Route
from starlette.requests import Request
from starlette.responses import Response, JSONResponse
import uvicorn

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.lowlevel import NotificationOptions
from mcp.server.sse import SseServerTransport
# For newer SDK versions, use:
# from mcp.server.streamableHttp import StreamableHTTPServerTransport

try:
    from elevenlabs import ElevenLabs
    from elevenlabs.conversational_ai.conversation import Conversation
    from elevenlabs.conversational_ai.default_audio_interface import DefaultAudioInterface
    ELEVENLABS_AVAILABLE = True
except ImportError:
    ELEVENLABS_AVAILABLE = False

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# Initialize FastMCP server
mcp = FastMCP(
    "elevenlabs-realtime-http",
    notification_options=NotificationOptions(
        prompts_changed=False,
        resources_changed=False,
        tools_changed=False,
    ),
)

# Store active SSE connections and conversations
sse_transports: dict[str, SseServerTransport] = {}
active_conversations: dict[str, Any] = {}


def get_elevenlabs_client() -> "ElevenLabs":
    """Get configured ElevenLabs client."""
    api_key = os.environ.get("ELEVENLABS_API_KEY")
    if not api_key:
        raise ValueError("ELEVENLABS_API_KEY environment variable is required")
    return ElevenLabs(api_key=api_key)


class RealtimeTranscriptStreamer:
    """Streams transcripts via MCP notifications."""

    def __init__(self, ctx: Context, conversation_id: str):
        self.ctx = ctx
        self.conversation_id = conversation_id
        self.transcript_lines: list[dict] = []
        self.is_active = True
        self._loop = asyncio.get_event_loop()

    def _run_async(self, coro):
        """Run async coroutine from sync callback."""
        asyncio.run_coroutine_threadsafe(coro, self._loop)

    def on_user_transcript(self, text: str) -> None:
        """Stream user transcript."""
        if not self.is_active or not text.strip():
            return
        self.transcript_lines.append({"speaker": "user", "text": text})
        self._run_async(self.ctx.info(f"[USER]: {text}"))
        self._run_async(self.ctx.report_progress(len(self.transcript_lines), None))

    def on_agent_response(self, text: str) -> None:
        """Stream agent response."""
        if not self.is_active or not text.strip():
            return
        self.transcript_lines.append({"speaker": "agent", "text": text})
        self._run_async(self.ctx.info(f"[AGENT]: {text}"))
        self._run_async(self.ctx.report_progress(len(self.transcript_lines), None))

    def on_agent_response_correction(self, original: str, corrected: str) -> None:
        """Stream agent correction."""
        if not self.is_active:
            return
        self.transcript_lines.append({
            "speaker": "agent",
            "text": corrected,
            "type": "correction"
        })
        self._run_async(self.ctx.info(f"[AGENT CORRECTION]: {corrected}"))

    def on_session_end(self) -> None:
        """Mark session as ended."""
        self.is_active = False
        self._run_async(self.ctx.info(f"[SESSION ENDED]"))

    def get_full_transcript(self) -> str:
        """Get complete transcript."""
        return "\n".join(
            f"[{e['speaker'].upper()}]: {e['text']}"
            for e in self.transcript_lines
        )


@mcp.tool()
async def start_realtime_conversation(
    agent_id: str,
    ctx: Context,
    initial_message: Optional[str] = None,
    max_duration_seconds: int = 300,
) -> str:
    """
    Start a real-time conversation with transcript streaming.

    Transcripts stream via MCP logging notifications in real-time.
    Use SSE or Streamable HTTP transport for optimal streaming.

    Args:
        agent_id: ElevenLabs agent ID
        initial_message: Optional first message
        max_duration_seconds: Maximum duration (default: 5 min)
    """
    if not ELEVENLABS_AVAILABLE:
        return "Error: ElevenLabs SDK not installed"

    try:
        client = get_elevenlabs_client()
    except ValueError as e:
        return f"Error: {e}"

    await ctx.info(f"[STARTING]: Conversation with agent {agent_id}")

    streamer = RealtimeTranscriptStreamer(ctx, f"conv_{agent_id}")

    try:
        audio_interface = DefaultAudioInterface()
    except Exception as e:
        return f"Error initializing audio: {e}"

    conversation = Conversation(
        client=client,
        agent_id=agent_id,
        requires_auth=False,
        audio_interface=audio_interface,
        callback_user_transcript=streamer.on_user_transcript,
        callback_agent_response=streamer.on_agent_response,
        callback_agent_response_correction=streamer.on_agent_response_correction,
        callback_end_session=streamer.on_session_end,
    )

    conv_id = f"conv_{uuid4().hex[:8]}"
    active_conversations[conv_id] = {
        "conversation": conversation,
        "streamer": streamer,
    }

    try:
        await ctx.info(f"[CONNECTED]: {conv_id} - Speak now!")
        conversation.start_session()

        if initial_message:
            await ctx.info(f"[SENDING]: {initial_message}")
            conversation.send_user_message(initial_message)

        result_id = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(
                None, conversation.wait_for_session_end
            ),
            timeout=max_duration_seconds
        )

    except asyncio.TimeoutError:
        await ctx.info(f"[TIMEOUT]: {max_duration_seconds}s limit reached")
        conversation.end_session()
    except Exception as e:
        await ctx.info(f"[ERROR]: {e}")
        conversation.end_session()
        raise
    finally:
        active_conversations.pop(conv_id, None)

    return f"""Conversation Complete!
ID: {result_id or conv_id}
Exchanges: {len(streamer.transcript_lines)}

=== Transcript ===
{streamer.get_full_transcript()}
"""


@mcp.tool()
async def list_conversations(ctx: Context) -> str:
    """List active conversations."""
    if not active_conversations:
        return "No active conversations"
    return "\n".join(
        f"- {cid}: {len(d['streamer'].transcript_lines)} exchanges"
        for cid, d in active_conversations.items()
    )


@mcp.tool()
async def end_conversation(conversation_id: str, ctx: Context) -> str:
    """End a specific conversation."""
    if conversation_id not in active_conversations:
        return f"Not found: {conversation_id}"

    data = active_conversations.pop(conversation_id)
    data["conversation"].end_session()
    data["streamer"].is_active = False

    return f"Ended: {conversation_id}\n\n{data['streamer'].get_full_transcript()}"


# =============================================================================
# HTTP Server Setup with SSE Transport
# =============================================================================

async def handle_sse(request: Request) -> Response:
    """
    SSE endpoint for establishing streaming connection.

    GET /sse - Establishes SSE stream for server-to-client notifications
    """
    session_id = str(uuid4())
    transport = SseServerTransport("/message")

    sse_transports[session_id] = transport

    # The SSE transport will handle streaming responses
    # This is a simplified example - actual implementation depends on MCP SDK version
    return await transport.handle_sse_request(request)


async def handle_message(request: Request) -> Response:
    """
    Message endpoint for client-to-server communication.

    POST /message - Receives MCP messages from client
    """
    session_id = request.query_params.get("sessionId")
    if not session_id or session_id not in sse_transports:
        return JSONResponse({"error": "Invalid session"}, status_code=400)

    transport = sse_transports[session_id]
    return await transport.handle_post_message(request)


async def handle_health(request: Request) -> Response:
    """Health check endpoint."""
    return JSONResponse({
        "status": "healthy",
        "server": "elevenlabs-realtime-mcp",
        "active_conversations": len(active_conversations),
        "active_sessions": len(sse_transports),
    })


# Starlette app with routes
app = Starlette(
    debug=True,
    routes=[
        Route("/sse", handle_sse, methods=["GET"]),
        Route("/message", handle_message, methods=["POST"]),
        Route("/health", handle_health, methods=["GET"]),
    ],
)


def main():
    """Run HTTP server."""
    port = int(os.environ.get("PORT", 8000))
    host = os.environ.get("HOST", "0.0.0.0")

    print(f"Starting ElevenLabs MCP Server with HTTP/SSE transport")
    print(f"Server: http://{host}:{port}")
    print(f"SSE endpoint: http://{host}:{port}/sse")
    print(f"Message endpoint: http://{host}:{port}/message")
    print(f"Health check: http://{host}:{port}/health")

    uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
    main()
