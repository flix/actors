///
/// An actor behavior is a function from an actor directory, a receiver (for incoming messages),
/// and a sender (its own mailbox for others to reply to) to an actor result.
/// The effect is polymorphic so the behavior can run in any region.
///
pub type alias ActorBehavior = ActorDirectory -> Receiver[Message] -> Mailbox -> ActorResult[String] \ {Chan, NonDet, IO}
