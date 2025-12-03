///
/// An actor system that demonstrates hierarchical actor structures.
/// Each nested actor at level > 0 forwards messages to a child actor.
/// The leaf actor (level 0) responds directly.
///
mod Nesting {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), sys -> {
            // Wait for initialization
            let _ = Channel.recv(Channel.timeout(200, TimeUnit.Milliseconds));
            // Create a channel for the response
            let (replySender, replyReceiver) = Channel.unbuffered();
            // Send a PING and wait for PONG answer
            discard ActorDirectory.send(sys, "level2", Message.Msg("PING", replySender));
            match Channel.recv(replyReceiver) {
                case Message.Msg("PONG", _) => println("Received PONG from nested actor!")
                case _ => println("Unexpected response!")
            };
            ()
        })

    ///
    /// Returns an actor system with nested actors at different levels.
    /// level2 -> level1 -> level0 (leaf)
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "level0" => leafActor,
            "level1" => forwardingActor("level0"),
            "level2" => forwardingActor("level1")
        };
        let dependencies = #{
            DependsOn("level1", "level0").
            DependsOn("level2", "level1").
        };
        { actors = actors, startPolicy = empty#startPolicy <+> dependencies | empty }
    }

    ///
    /// A leaf actor that responds to PING with PONG.
    ///
    pub def leafActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Nested L0] Ready (leaf).");
                Channel.send(Ready.Ready, c);
                leafActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[Nested L0] Stopped.");
                ActorResult.Done
            case Message.Msg("PING", replyTo) =>
                println("[Nested L0] Responding with PONG.");
                Channel.send(Message.Msg("PONG", replyTo), replyTo);
                leafActor(dir, receiver, mailbox)
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(leafActor, "Unexpected message: ${msg}")
        }

    ///
    /// A forwarding actor that passes PING messages to a child actor.
    ///
    pub def forwardingActor(childName: String, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Nested] Ready, forwarding to ${childName}.");
                Channel.send(Ready.Ready, c);
                forwardingActor(childName, dir, receiver, mailbox)
            case Message.Stop =>
                println("[Nested] Stopped.");
                ActorResult.Done
            case Message.Msg("PING", replyTo) =>
                println("[Nested] Forwarding PING to ${childName}.");
                match ActorDirectory.getActor(dir, childName) {
                    case Some(child) => Channel.send(Message.Msg("PING", replyTo), child)
                    case None => println("[Nested] Child ${childName} not found!")
                };
                forwardingActor(childName, dir, receiver, mailbox)
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(forwardingActor(childName), "Unexpected message: ${msg}")
        }

}
