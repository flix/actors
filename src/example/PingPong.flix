///
/// An actor system with two actors that sends pings and pongs.
///
mod PingPong {

    ///
    /// The main entry point for the single actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait a bit for the actors to process messages
            let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with a ping actor and a pong actor.
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "ping" => pingActor(2),
            "pong" => pongActor(2)
        };
        { actors = actors | empty }
    }

    ///
    /// An actor that sends ping messages.
    ///
    pub def pingActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                // Send a message to ourselves to trigger the first ping
                Channel.send(Message.Msg("Pong", mailbox), mailbox);
                pingActor(n, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("Pong", _) if n == 0 =>
                println("pingActor is done.");
                ActorResult.Done
            case Message.Msg("Pong", _) =>
                println("Received Pong!");
                match ActorDirectory.getActor(dir, "pong") {
                    case None => pingActor(n, dir, receiver, mailbox)
                    case Some(pongMailbox) =>
                        Channel.send(Message.Msg("Ping", mailbox), pongMailbox);
                        println("Sent Ping!");
                        pingActor(n - 1, dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(pingActor(n), "Unexpected message: ${msg}")
        }

    ///
    /// An actor that sends pong messages.
    ///
    pub def pongActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                pongActor(n, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("Ping", _) if n == 0 =>
                println("pongActor is done.");
                ActorResult.Done
            case Message.Msg("Ping", _) =>
                println("Received Ping!");
                match ActorDirectory.getActor(dir, "ping") {
                    case None => pongActor(n, dir, receiver, mailbox)
                    case Some(pingMailbox) =>
                        Channel.send(Message.Msg("Pong", mailbox), pingMailbox);
                        println("Sent Pong!");
                        pongActor(n - 1, dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(pongActor(n), "Unexpected message: ${msg}")
        }

}
