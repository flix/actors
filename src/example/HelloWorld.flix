///
/// An actor system with a single actor that prints hello and goodbye.
///
mod HelloWorld {

    ///
    /// The main entry point for the single actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait a bit for the actor to process messages
            let _ = Channel.recv(Channel.timeout(100, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with one hello world actor.
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "helloWorld" => helloWorld
        };
        { actors = actors | empty }
    }

    ///
    /// An actor that prints hello world and then terminates.
    ///
    pub def helloWorld(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("Hello World!");
                Channel.send(Ready.Ready, c);
                helloWorld(dir, receiver, mailbox)
            case Message.Stop =>
                println("Goodbye World!");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(helloWorld, "Unexpected message: ${msg}")
        }

}
