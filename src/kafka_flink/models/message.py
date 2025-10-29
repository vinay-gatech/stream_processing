"""
Chat message data models.
"""

from pydantic import BaseModel


class ChatMessage(BaseModel):
    """Chat message model with unique identifiers."""
    
    chat_id: str
    message_id: str
    sender: str
    recipient: str


class ChatMessageRequest(BaseModel):
    """Request model for creating chat messages."""
    
    sender: str
    recipient: str

