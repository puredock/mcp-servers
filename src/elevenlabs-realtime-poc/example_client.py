"""
Example MCP Client for Real-Time Transcript Streaming

This client demonstrates how to connect to the ElevenLabs MCP server
and receive real-time transcript notifications.

Usage:
    python example_client.py <agent_id>
"""

import asyncio
import sys
from typing import Any

from mcp import ClientSession
from mcp.client.stdio import stdio_client, StdioServerParameters
from mcp.types import (
    LoggingMessageNotification,
    ProgressNotification,
)


class TranscriptStreamingClient:
    """
    MCP client that handles real-time transcript streaming.

    This client:
    1. Connects to the ElevenLabs MCP server
    2. Calls the start_realtime_conversation tool
    3. Listens for logging and progress notifications
    4. Displays transcripts in real-time as they arrive
    """

    def __init__(self):
        self.session: ClientSession | None = None
        self.transcript_lines: list[str] = []

    async def handle_notification(self, notification: Any) -> None:
        """
        Handle incoming notifications from the MCP server.

        This is where real-time transcript lines are received and displayed.
        """
        if isinstance(notification, LoggingMessageNotification):
            # Logging notifications contain transcript lines
            level = notification.params.level
            data = notification.params.data

            # Display the transcript line immediately
            if isinstance(data, str):
                print(data, flush=True)
                self.transcript_lines.append(data)
            else:
                print(f"[{level}] {data}", flush=True)

        elif isinstance(notification, ProgressNotification):
            # Progress notifications show conversation progress
            progress = notification.params.progress
            total = notification.params.total

            if total:
                print(f"Progress: {progress}/{total}", flush=True)
            # Note: We don't print when total is None to avoid clutter

    async def connect_and_stream(
        self,
        agent_id: str,
        initial_message: str | None = None,
    ) -> str:
        """
        Connect to the MCP server and start a streaming conversation.

        Args:
            agent_id: The ElevenLabs agent ID
            initial_message: Optional initial message to send

        Returns:
            The final conversation result
        """
        # Server parameters for stdio connection
        server_params = StdioServerParameters(
            command="python",
            args=["server.py"],
            env=None,  # Inherits ELEVENLABS_API_KEY from environment
        )

        print(f"Connecting to ElevenLabs MCP server...")
        print(f"Agent ID: {agent_id}")
        print("-" * 50)

        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                self.session = session

                # Initialize the connection
                await session.initialize()

                # Set up notification handler
                # Note: The actual notification handling depends on the MCP client
                # implementation. This is a conceptual example.

                print("Starting real-time conversation...")
                print("=" * 50)

                # Call the streaming conversation tool
                result = await session.call_tool(
                    "start_realtime_conversation",
                    arguments={
                        "agent_id": agent_id,
                        "initial_message": initial_message,
                        "max_duration_seconds": 120,
                    },
                )

                print("=" * 50)
                print("Conversation ended.")

                # Return the final result
                if result.content:
                    return result.content[0].text if hasattr(result.content[0], 'text') else str(result.content[0])
                return "No result"


async def main():
    """Main entry point."""
    if len(sys.argv) < 2:
        print("Usage: python example_client.py <agent_id> [initial_message]")
        print("")
        print("Environment variables:")
        print("  ELEVENLABS_API_KEY - Your ElevenLabs API key")
        sys.exit(1)

    agent_id = sys.argv[1]
    initial_message = sys.argv[2] if len(sys.argv) > 2 else None

    client = TranscriptStreamingClient()
    result = await client.connect_and_stream(agent_id, initial_message)

    print("\n" + "=" * 50)
    print("Final Result:")
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
