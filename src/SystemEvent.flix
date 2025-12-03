///
/// An internal data type of events used to manage the actor system.
///
/// Note: Must not be used directly by clients of the actor library.
///
pub enum SystemEvent {
    ///
    /// A message that represents that the actor has started and is ready to receive messages.
    ///
    /// @param the name of the actor.
    ///
    case ActorReady(String)

    ///
    /// A message that represents that an actor has terminated normally.
    ///
    /// @param the name of the actor.
    ///
    case ActorDone(String)

    ///
    /// A message that represents that the actor has crashed, but it can still be resumed.
    ///
    /// @param the name of the actor.
    /// @param the resumable behavior.
    ///
    case ActorResumableCrash(String, ActorBehavior)

    ///
    /// A message that represents that the actor has crashed and cannot be resumed.
    ///
    /// @param the name of the actor.
    ///
    case ActorNonResumableCrash(String)

    ///
    /// A command that the actor system should start.
    ///
    case SystemStart

    ///
    /// A command that the actor system should shutdown.
    ///
    /// @param the sender on which the `Unit` value is sent once the shutdown has completed.
    ///
    case SystemShutdown(Sender[Unit])

    ///
    /// A command to send a message to a running actor.
    ///
    /// @param name: the name of the actor
    /// @param msg: the message to send
    /// @param c: the reply sender
    ///
    case SendMessage(String, Message, Sender[Bool])

    ///
    /// A command to get the mailbox of an actor
    ///
    /// @param name: the name of the actor
    /// @param c: the reply sender
    ///
    case GetActor(String, Sender[Option[Mailbox]])

    ///
    /// A command to dynamically create a new actor
    ///
    /// @param parent: the name of the actor that is creating another actor
    /// @param beh: the behavior of the created actor
    /// @param category: the category of the created actor
    /// @param c: the reply sender
    ///
    case CreateActor(String, ActorBehavior, String, Sender[Mailbox])
}
