///
/// A simple actor system that consists of:
///
/// - 1x counterActor that maintains an internal counter.
/// - 2x workerActors that increment the counter.
///
mod Counter {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait a bit for the actors to process messages
            let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with one counter actor and multiple worker actors.
    ///
    /// The actor system uses empty policies with dependency declarations.
    ///
    pub def system(): ActorSystem = {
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
    /// The counter can be incremented, decremented, and its value retrieved.
    ///
    /// The actor non-resumably crashes if the counter overflows.
    /// The actor resumably crashes if the counter becomes negative.
    ///
    pub def counterActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                counterActor(n, dir, receiver, mailbox)
            case Message.Stop =>
                println("Counter stopped with value: ${n}");
                ActorResult.Done
            case Message.Msg("GET", replyTo) =>
                Channel.send(Message.Msg("${n}", mailbox), replyTo);
                counterActor(n, dir, receiver, mailbox)
            case Message.Msg("INC", _) =>
                println("Counter incremented to: ${n + 1}");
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
                // Send a message to ourselves to start working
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
