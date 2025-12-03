///
/// An actor system that demonstrates how an actor can change its behavior (i.e. "become" another actor).
///
mod Become {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), sys -> {
            // Wait for the system to start
            let _ = Channel.recv(Channel.timeout(50, TimeUnit.Milliseconds));
            // Send HELO messages to trigger behavior change
            discard ActorDirectory.send(sys, "greetingActor", Message.Msg("HELO", Channel.unbuffered() |> fst));
            discard ActorDirectory.send(sys, "greetingActor", Message.Msg("HELO", Channel.unbuffered() |> fst));
            discard ActorDirectory.send(sys, "greetingActor", Message.Msg("HELO", Channel.unbuffered() |> fst));
            discard ActorDirectory.send(sys, "greetingActor", Message.Msg("HELO", Channel.unbuffered() |> fst));
            discard ActorDirectory.send(sys, "greetingActor", Message.Msg("HELO", Channel.unbuffered() |> fst));
            discard ActorDirectory.send(sys, "greetingActor", Message.Msg("HELO", Channel.unbuffered() |> fst));
            // Wait for messages to be processed
            let _ = Channel.recv(Channel.timeout(100, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns the actor system.
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "greetingActor" => danishGreetingActor(2)
        };
        { actors = actors | empty }
    }

    ///
    /// An actor that prints a greeting in Danish.
    /// After n greetings, it "becomes" the Swedish greeting actor.
    ///
    pub def danishGreetingActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                danishGreetingActor(n, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("HELO", _) =>
                println("Hejsa!");
                if (n > 0)
                    danishGreetingActor(n - 1, dir, receiver, mailbox)
                else
                    swedishGreetingActor(dir, receiver, mailbox)
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(danishGreetingActor(0), "Unexpected message: ${msg}")
        }

    ///
    /// An actor that prints a greeting in Swedish.
    ///
    pub def swedishGreetingActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                swedishGreetingActor(dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("HELO", _) =>
                println("Hej da!");
                swedishGreetingActor(dir, receiver, mailbox)
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(swedishGreetingActor, "Unexpected message: ${msg}")
        }

}
