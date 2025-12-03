///
/// An actor message is one of:
///
/// - a `Start` message that instructs an actor to start. The start message includes a reply sender
///   on which the actor must send `Ready` when it is ready to start processing messages.
///
/// - a `Stop` message that instructs an actor to immediately shutdown.
///
/// - A `Msg` with an underlying message and the mailbox (sender) of the sender actor.
///
pub enum Message {
    case Start(Sender[Ready])
    case Stop
    case Msg(String, Mailbox)
}
