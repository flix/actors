///
/// An actor system with a master-worker model.
///
/// If a worker actor crashes *once* it is restarted. If it crashes again, everything is stopped.
///
mod RestartAndStop {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait for the system to run
            let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with a master and multiple worker actors.
    /// Workers restart once on crash, but crash twice triggers full stop.
    ///
    /// State codes for Log: Running=1, NonResumablyCrashed=4
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "master" => masterActor(Nil),
            "worker1" => workerActor,
            "worker2" => workerActor,
            "worker3" => workerActor
        };
        let restartPolicy = #{
            // Compute the actors that have non-resumably crashed more than once.
            // Log uses Int32 state codes: Running=1, NonResumablyCrashed=4
            Blocked(x) :-
                Log(x, 1, 4, timestamp1),
                Log(x, 1, 4, timestamp2),
                if (timestamp1 != timestamp2).

            // Restart non-resumably crashed actors that haven't crashed twice
            Start(x) :- NonResumablyCrashed(x), not Blocked(x).

            // If any worker has crashed twice, stop all actors
            Stop(x) :- Actor(x), Blocked("worker1").
            Stop(x) :- Actor(x), Blocked("worker2").
            Stop(x) :- Actor(x), Blocked("worker3").
        };
        { actors = actors, restartPolicy = restartPolicy | empty }
    }

    ///
    /// A master actor that communicates with its workers.
    ///
    pub def masterActor(workers: List[Mailbox], dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Master] Ready");
                // Look up worker mailboxes
                let w1 = ActorDirectory.getActor(dir, "worker1");
                let w2 = ActorDirectory.getActor(dir, "worker2");
                let w3 = ActorDirectory.getActor(dir, "worker3");
                let workerList = List.filterMap(x -> x, w1 :: w2 :: w3 :: Nil);
                // Start work loop
                Channel.send(Message.Msg("GO", mailbox), mailbox);
                Channel.send(Ready.Ready, c);
                masterActor(workerList, dir, receiver, mailbox)
            case Message.Stop =>
                println("[Master] Stopped.");
                ActorResult.Done
            case Message.Msg("GO", _) =>
                // Send work or crash message to workers
                List.forEachWithIndex((i, worker) -> {
                    if (i == 0) {
                        // First worker will crash
                        Channel.send(Message.Msg("KABOOM", mailbox), worker)
                    } else {
                        Channel.send(Message.Msg("WORK", mailbox), worker)
                    }
                }, workers);
                // Wait a bit then send another round
                let _ = Channel.recv(Channel.timeout(50, TimeUnit.Milliseconds));
                Channel.send(Message.Msg("GO", mailbox), mailbox);
                masterActor(workers, dir, receiver, mailbox)
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(masterActor(workers), "Unexpected message: ${msg}")
        }

    ///
    /// A worker actor that can work or explode.
    ///
    pub def workerActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Worker] Ready.");
                Channel.send(Ready.Ready, c);
                workerActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[Worker] Stopped.");
                ActorResult.Done
            case Message.Msg("WORK", _) =>
                println("[Worker] Working.");
                workerActor(dir, receiver, mailbox)
            case Message.Msg("KABOOM", _) =>
                println("[Worker] Kaboom!");
                ActorResult.NonResumableCrash("WHAM!")
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(workerActor, "Unexpected message: ${msg}")
        }

}
