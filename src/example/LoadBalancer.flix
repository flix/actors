///
/// An actor system with an actor that sends pings to a load balancer.
/// The load balancer distributes pings to worker actors in round-robin fashion.
///
mod LoadBalancer {

    ///
    /// The main entry point for the load balancer actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), sys -> {
            // Wait for initialization
            let _ = Channel.recv(Channel.timeout(200, TimeUnit.Milliseconds));
            // Create a channel to receive completion notification
            let (doneSender, doneReceiver) = Channel.unbuffered();
            // Start the ping actor
            discard ActorDirectory.send(sys, "ping", Message.Msg("Start", doneSender));
            // Wait for completion
            let _ = Channel.recv(doneReceiver);
            ()
        })

    ///
    /// Returns an actor system with a ping actor, load balancer, and pong workers.
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "ping" => pingActor(5),
            "pongMaster" => loadBalancer("pong1" :: "pong2" :: "pong3" :: Nil),
            "pong1" => pongActor,
            "pong2" => pongActor,
            "pong3" => pongActor
        };
        let dependencies = #{
            DependsOn("pongMaster", "ping").
            DependsOn("pongMaster", "pong1").
            DependsOn("pongMaster", "pong2").
            DependsOn("pongMaster", "pong3").
        };
        { actors = actors, startPolicy = empty#startPolicy <+> dependencies | empty }
    }

    ///
    /// An actor that sends ping messages.
    ///
    pub def pingActor(n: Int32, dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                pingActor(n, dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("Start", replyTo) =>
                // Start ourselves by sending a Pong message
                Channel.send(Message.Msg("Pong", replyTo), mailbox);
                pingActor(n, dir, receiver, mailbox)
            case Message.Msg("Pong", replyTo) if n == 0 =>
                println("pingActor is done.");
                // Notify that we're done
                Channel.send(Message.Msg("Done", replyTo), replyTo);
                ActorResult.Done
            case Message.Msg("Pong", replyTo) =>
                println("Received Pong!");
                match ActorDirectory.getActor(dir, "pongMaster") {
                    case None => pingActor(n, dir, receiver, mailbox)
                    case Some(lb) =>
                        Channel.send(Message.Msg("Ping", replyTo), lb);
                        println("Sent Ping!");
                        pingActor(n - 1, dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(pingActor(n), "Unexpected message: ${msg}")
        }

    ///
    /// An actor that sends pong messages when it receives ping messages.
    ///
    pub def pongActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                Channel.send(Ready.Ready, c);
                pongActor(dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("Ping", replyTo) =>
                println("Received Ping!");
                match ActorDirectory.getActor(dir, "ping") {
                    case None => pongActor(dir, receiver, mailbox)
                    case Some(pingMb) =>
                        Channel.send(Message.Msg("Pong", replyTo), pingMb);
                        println("Sent Pong!");
                        pongActor(dir, receiver, mailbox)
                }
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(pongActor, "Unexpected message: ${msg}")
        }

    ///
    /// A load balancer that distributes messages to workers in round-robin fashion.
    ///
    pub def loadBalancer(actorNames: List[String], dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                let workers = List.foldLeft((acc, name) ->
                    match ActorDirectory.getActor(dir, name) {
                        case Some(mb) => mb :: acc
                        case None => acc
                    }, Nil, actorNames);
                Channel.send(Ready.Ready, c);
                if (List.isEmpty(workers)) {
                    ActorResult.NonResumableCrash("Where are my workers?")
                } else {
                    loadBalancerInitialized(workers, dir, receiver, mailbox)
                }
            case Message.Stop => ActorResult.Done
            case Message.Msg(_, _) => ActorResult.NonResumableCrash("I haven't been initialized properly!")
        }

    ///
    /// The load balancer after initialization with worker references.
    ///
    pub def loadBalancerInitialized(workers: List[Mailbox], dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(_) => ActorResult.NonResumableCrash("Wrong initialization")
            case Message.Stop => ActorResult.Done
            case Message.Msg(m, replyTo) =>
                match workers {
                    case Nil => ActorResult.NonResumableCrash("Where are my workers?")
                    case worker :: _ =>
                        Channel.send(Message.Msg(m, replyTo), worker);
                        loadBalancerInitialized(List.rotateLeft(1, workers), dir, receiver, mailbox)
                }
        }

}
