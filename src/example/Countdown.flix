///
/// An actor system with a single actor that performs a countdown and then explodes.
/// The actor system can restart it for it to happen all over again.
///
mod Countdown {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait for the countdown to complete
            let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with one countdown actor.
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "countdown" => countdownActor(5)
        };
        { actors = actors | empty }
    }

    ///
    /// An actor that performs a countdown and then explodes.
    ///
    pub def countdownActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("Ready...");
                Channel.send(Ready.Ready, c);
                // Send a message to ourselves to start the countdown
                Channel.send(Message.Msg("TICK", mailbox), mailbox);
                countdownActor(n, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("TICK", _) =>
                if (n == 0) {
                    println("KABOOM!");
                    ActorResult.NonResumableCrash("KABOOM!")
                } else {
                    println("Tick-Tock (${n})");
                    Channel.send(Message.Msg("TICK", mailbox), mailbox);
                    countdownActor(n - 1, dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(countdownActor(n), "Unexpected message: ${msg}")
        }

}
