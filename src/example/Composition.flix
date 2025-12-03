///
/// An actor system that demonstrates how we can compose two actor systems into a single one.
///
mod Composition {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} = {
        // Compose the two systems together.
        match ActorSystem.compose(countdownSystem(), counterSystem()) {
            case Some(s) =>
                ActorSystem.withActorSystem(s, _sys -> {
                    // Wait for systems to run
                    let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
                    ()
                })
            case None => println("Failed to compose actor systems (name collision)")
        }
    }

    ///
    /// Returns an actor system with one countdown actor.
    ///
    pub def countdownSystem(): ActorSystem = {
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
                println("[Countdown] Ready...");
                Channel.send(Ready.Ready, c);
                Channel.send(Message.Msg("TICK", mailbox), mailbox);
                countdownActor(n, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("TICK", _) =>
                if (n == 0) {
                    println("[Countdown] KABOOM!");
                    ActorResult.NonResumableCrash("KABOOM!")
                } else {
                    println("[Countdown] Tick-Tock (${n})");
                    Channel.send(Message.Msg("TICK", mailbox), mailbox);
                    countdownActor(n - 1, dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(countdownActor(n), "Unexpected message: ${msg}")
        }

    ///
    /// Returns an actor system with one counter actor and multiple worker actors.
    ///
    pub def counterSystem(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "counter" => counterActor(0),
            "worker1" => workerActor(None),
            "worker2" => workerActor(None)
        };
        let dependencies = #{
            DependsOn("worker1", "counter").
            DependsOn("worker2", "counter").
        };
        { actors = actors, startPolicy = empty#startPolicy <+> dependencies | empty }
    }

    ///
    /// An actor that maintains an internal counter.
    ///
    pub def counterActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                counterActor(n, dir, receiver, mailbox)
            case Message.Stop =>
                println("[Counter] Stopped with value: ${n}");
                ActorResult.Done
            case Message.Msg("GET", replyTo) =>
                Channel.send(Message.Msg("${n}", mailbox), replyTo);
                counterActor(n, dir, receiver, mailbox)
            case Message.Msg("INC", _) =>
                println("[Counter] Incremented to: ${n + 1}");
                if (n < 2147483647)
                    counterActor(n + 1, dir, receiver, mailbox)
                else
                    ActorResult.NonResumableCrash("Counter overflowed.")
            case Message.Msg("DEC", _) =>
                if (n == 0)
                    ActorResult.ResumableCrash(counterActor(n), "Counter about to become negative.")
                else
                    counterActor(n - 1, dir, receiver, mailbox)
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(counterActor(n), "Unexpected message: ${msg}")
        }

    ///
    /// An actor that requests the counter actor to increment its number.
    ///
    pub def workerActor(counterMailbox: Option[Mailbox], dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                let counter = ActorDirectory.getActor(dir, "counter");
                // Send messages to ourselves to start working
                Channel.send(Message.Msg("WORK", mailbox), mailbox);
                Channel.send(Message.Msg("WORK", mailbox), mailbox);
                Channel.send(Message.Msg("WORK", mailbox), mailbox);
                Channel.send(Ready.Ready, c);
                workerActor(counter, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("WORK", _) =>
                match counterMailbox {
                    case None => ActorResult.NonResumableCrash("Where did the counterActor go?")
                    case Some(counter) =>
                        Channel.send(Message.Msg("INC", mailbox), counter);
                        workerActor(counterMailbox, dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(workerActor(counterMailbox), "Unexpected message: ${msg}")
        }

}
