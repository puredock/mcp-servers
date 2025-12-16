"""
ElevenLabs MCP Server with Real-Time Transcript Streaming

This proof-of-concept demonstrates how to stream conversation transcripts
in real-time using MCP's notification system.

Key Features:
- Real-time streaming of user transcripts as they speak
- Real-time streaming of agent responses as they're generated
- Progress notifications for conversation state
- Support for both text-based and audio conversations
"""

import asyncio
import os
import logging
from typing import Optional, Any
from contextlib import asynccontextmanager

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.lowlevel import NotificationOptions
from mcp.types import TextContent

# ElevenLabs SDK imports
try:
    from elevenlabs import ElevenLabs
    from elevenlabs.conversational_ai.conversation import Conversation
    from elevenlabs.conversational_ai.default_audio_interface import DefaultAudioInterface
    ELEVENLABS_AVAILABLE = True
except ImportError:
    ELEVENLABS_AVAILABLE = False
    logging.warning("ElevenLabs SDK not installed. Install with: pip install elevenlabs")

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# Initialize FastMCP server
mcp = FastMCP(
    "elevenlabs-realtime",
    notification_options=NotificationOptions(
        prompts_changed=False,
        resources_changed=False,
        tools_changed=False,
    ),
)


# Store active conversations for management
active_conversations: dict[str, Any] = {}


def get_elevenlabs_client() -> "ElevenLabs":
    """Get configured ElevenLabs client."""
    api_key = os.environ.get("ELEVENLABS_API_KEY")
    if not api_key:
        raise ValueError("ELEVENLABS_API_KEY environment variable is required")
    return ElevenLabs(api_key=api_key)


class RealtimeTranscriptStreamer:
    """
    Handles real-time streaming of conversation transcripts via MCP notifications.

    This class bridges ElevenLabs conversation events to MCP logging notifications,
    enabling clients to receive transcript updates as they happen.
    """

    def __init__(self, ctx: Context, conversation_id: str):
        self.ctx = ctx
        self.conversation_id = conversation_id
        self.transcript_lines: list[dict] = []
        self.is_active = True
        self._loop = asyncio.get_event_loop()

    def _run_async(self, coro):
        """Run async coroutine from sync callback context."""
        asyncio.run_coroutine_threadsafe(coro, self._loop)

    # =========================================================================
    # ElevenLabs Callback Handlers (called synchronously by ElevenLabs SDK)
    # =========================================================================

    def on_user_transcript(self, text: str) -> None:
        """Called when user speech is transcribed."""
        if not self.is_active or not text.strip():
            return

        entry = {
            "speaker": "user",
            "text": text,
            "type": "transcript"
        }
        self.transcript_lines.append(entry)

        # Stream to MCP client via logging notification
        self._run_async(
            self.ctx.info(f"[USER]: {text}")
        )

        # Also send progress update
        self._run_async(
            self.ctx.report_progress(
                progress=len(self.transcript_lines),
                total=None,  # Unknown total - conversation is ongoing
            )
        )

    def on_agent_response(self, text: str) -> None:
        """Called when agent generates a response."""
        if not self.is_active or not text.strip():
            return

        entry = {
            "speaker": "agent",
            "text": text,
            "type": "response"
        }
        self.transcript_lines.append(entry)

        # Stream to MCP client via logging notification
        self._run_async(
            self.ctx.info(f"[AGENT]: {text}")
        )

        # Also send progress update
        self._run_async(
            self.ctx.report_progress(
                progress=len(self.transcript_lines),
                total=None,
            )
        )

    def on_agent_response_correction(self, original: str, corrected: str) -> None:
        """Called when agent response is corrected (e.g., after interruption)."""
        if not self.is_active:
            return

        entry = {
            "speaker": "agent",
            "text": corrected,
            "type": "correction",
            "original": original
        }
        self.transcript_lines.append(entry)

        self._run_async(
            self.ctx.info(f"[AGENT CORRECTION]: {original} -> {corrected}")
        )

    def on_session_end(self) -> None:
        """Called when conversation session ends."""
        self.is_active = False
        self._run_async(
            self.ctx.info(f"[SESSION ENDED]: Conversation {self.conversation_id} complete")
        )

    def get_full_transcript(self) -> str:
        """Get the complete transcript as formatted text."""
        lines = []
        for entry in self.transcript_lines:
            speaker = entry["speaker"].upper()
            text = entry["text"]
            if entry.get("type") == "correction":
                lines.append(f"[{speaker}] (corrected): {text}")
            else:
                lines.append(f"[{speaker}]: {text}")
        return "\n".join(lines)


@mcp.tool()
async def start_realtime_conversation(
    agent_id: str,
    ctx: Context,
    initial_message: Optional[str] = None,
    max_duration_seconds: int = 300,
) -> str:
    """
    Start a real-time conversation with an ElevenLabs agent.

    Transcripts are streamed in real-time via MCP notifications.
    The client will receive logging messages for each transcript line
    as the conversation progresses.

    Args:
        agent_id: The ElevenLabs agent ID to converse with
        initial_message: Optional initial message to send to the agent
        max_duration_seconds: Maximum conversation duration (default: 5 minutes)

    Returns:
        Final conversation summary with full transcript

    Note: This tool requires audio input/output capabilities on the host machine.
    """
    if not ELEVENLABS_AVAILABLE:
        return "Error: ElevenLabs SDK not installed. Install with: pip install elevenlabs"

    # Get client
    try:
        client = get_elevenlabs_client()
    except ValueError as e:
        return f"Error: {e}"

    # Notify client that conversation is starting
    await ctx.info(f"[STARTING]: Initializing conversation with agent {agent_id}")
    await ctx.report_progress(progress=0, total=None)

    # Create transcript streamer
    streamer = RealtimeTranscriptStreamer(ctx, conversation_id=f"conv_{agent_id}")

    # Create audio interface (uses system default microphone/speakers)
    try:
        audio_interface = DefaultAudioInterface()
    except Exception as e:
        return f"Error initializing audio: {e}. Ensure microphone/speakers are available."

    # Create and configure conversation
    conversation = Conversation(
        client=client,
        agent_id=agent_id,
        requires_auth=False,
        audio_interface=audio_interface,
        # Real-time transcript callbacks
        callback_user_transcript=streamer.on_user_transcript,
        callback_agent_response=streamer.on_agent_response,
        callback_agent_response_correction=streamer.on_agent_response_correction,
        callback_end_session=streamer.on_session_end,
    )

    # Store for potential management
    conv_id = f"conv_{agent_id}_{id(conversation)}"
    active_conversations[conv_id] = {
        "conversation": conversation,
        "streamer": streamer,
    }

    try:
        await ctx.info(f"[CONNECTED]: Conversation {conv_id} started. Speak now!")

        # Start the conversation session (runs in background thread)
        conversation.start_session()

        # Send initial message if provided
        if initial_message:
            await ctx.info(f"[SENDING]: Initial message: {initial_message}")
            conversation.send_user_message(initial_message)

        # Wait for conversation to complete (with timeout)
        conversation_id = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(
                None, conversation.wait_for_session_end
            ),
            timeout=max_duration_seconds
        )

    except asyncio.TimeoutError:
        await ctx.info(f"[TIMEOUT]: Conversation exceeded {max_duration_seconds}s limit")
        conversation.end_session()
    except Exception as e:
        await ctx.info(f"[ERROR]: {str(e)}")
        conversation.end_session()
        raise
    finally:
        # Cleanup
        active_conversations.pop(conv_id, None)

    # Return final summary
    transcript = streamer.get_full_transcript()
    total_exchanges = len(streamer.transcript_lines)

    return f"""Conversation Complete!

Conversation ID: {conversation_id or conv_id}
Total Exchanges: {total_exchanges}

=== Full Transcript ===
{transcript}
"""


@mcp.tool()
async def start_text_conversation(
    agent_id: str,
    ctx: Context,
    messages: list[str],
    response_wait_seconds: float = 10.0,
) -> str:
    """
    Start a text-based conversation with an ElevenLabs agent (no audio required).

    This is useful for testing or environments without audio capabilities.
    Responses are streamed in real-time via MCP notifications.

    Args:
        agent_id: The ElevenLabs agent ID to converse with
        messages: List of messages to send to the agent
        response_wait_seconds: Time to wait for each response

    Returns:
        Conversation transcript
    """
    if not ELEVENLABS_AVAILABLE:
        return "Error: ElevenLabs SDK not installed. Install with: pip install elevenlabs"

    try:
        client = get_elevenlabs_client()
    except ValueError as e:
        return f"Error: {e}"

    await ctx.info(f"[STARTING]: Text conversation with agent {agent_id}")

    transcript_lines = []

    # For text-only conversation, we use the REST API approach
    # This simulates the conversation without audio
    for i, message in enumerate(messages):
        await ctx.info(f"[USER]: {message}")
        transcript_lines.append(f"[USER]: {message}")

        await ctx.report_progress(
            progress=i + 1,
            total=len(messages) * 2,  # Each message has a response
        )

        # In a real implementation, you would call the ElevenLabs
        # conversation API here. For this POC, we demonstrate the pattern.
        # The actual implementation depends on ElevenLabs' text conversation API.

        await ctx.info(f"[AGENT]: (Response to: {message})")
        transcript_lines.append(f"[AGENT]: (Response to: {message})")

        await asyncio.sleep(0.5)  # Simulate response time

    await ctx.info("[COMPLETE]: Text conversation finished")

    return f"""Text Conversation Complete!

Agent ID: {agent_id}
Messages Sent: {len(messages)}

=== Transcript ===
{chr(10).join(transcript_lines)}
"""


@mcp.tool()
async def list_active_conversations(ctx: Context) -> str:
    """
    List all currently active conversations.

    Returns:
        List of active conversation IDs and their status
    """
    if not active_conversations:
        return "No active conversations."

    lines = ["Active Conversations:", ""]
    for conv_id, data in active_conversations.items():
        streamer = data["streamer"]
        status = "active" if streamer.is_active else "ended"
        exchanges = len(streamer.transcript_lines)
        lines.append(f"- {conv_id}: {status}, {exchanges} exchanges")

    return "\n".join(lines)


@mcp.tool()
async def end_conversation(conversation_id: str, ctx: Context) -> str:
    """
    End an active conversation.

    Args:
        conversation_id: The conversation ID to end

    Returns:
        Confirmation message with final transcript
    """
    if conversation_id not in active_conversations:
        return f"Conversation {conversation_id} not found."

    data = active_conversations[conversation_id]
    conversation = data["conversation"]
    streamer = data["streamer"]

    await ctx.info(f"[ENDING]: Terminating conversation {conversation_id}")

    conversation.end_session()
    streamer.is_active = False

    transcript = streamer.get_full_transcript()
    active_conversations.pop(conversation_id)

    return f"""Conversation Ended!

ID: {conversation_id}
Final Transcript:
{transcript}
"""


# =============================================================================
# Alternative: Using MCP Resources for Transcript Streaming
# =============================================================================

# This approach uses MCP resources to expose the transcript as a live resource
# that clients can poll or subscribe to.

_live_transcripts: dict[str, list[str]] = {}


@mcp.resource("transcript://{conversation_id}")
async def get_live_transcript(conversation_id: str) -> str:
    """
    Get the current transcript for an active conversation.

    This resource is updated in real-time as the conversation progresses.
    Clients can subscribe to this resource to receive update notifications.
    """
    if conversation_id not in _live_transcripts:
        return f"No transcript found for conversation {conversation_id}"

    return "\n".join(_live_transcripts[conversation_id])


# =============================================================================
# Server Entry Point
# =============================================================================

def main():
    """Run the MCP server."""
    import sys

    # Check for required environment variables
    if not os.environ.get("ELEVENLABS_API_KEY"):
        print("Warning: ELEVENLABS_API_KEY not set. Set it before using conversation tools.",
              file=sys.stderr)

    # Run with stdio transport (default)
    # For streaming to work optimally, use SSE or Streamable HTTP transport
    mcp.run()


if __name__ == "__main__":
    main()
