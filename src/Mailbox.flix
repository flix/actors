///
/// A mailbox is the sender side of a message channel.
/// Used by external code to send messages to an actor.
///
pub type alias Mailbox = Sender[Message]
