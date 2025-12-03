///
/// An actor system with a master-worker model where a crash in a worker
/// restarts both the worker and the master (parent supervision pattern).
///
mod RestartParent {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), sys -> {
            // Wait for initialization
            let _ = Channel.recv(Channel.timeout(50, TimeUnit.Milliseconds));
            // Trigger a crash in worker2
            discard ActorDirectory.send(sys, "worker2", Message.Msg("OHNO", Channel.unbuffered() |> fst));
            // Wait for restart cycle
            let _ = Channel.recv(Channel.timeout(200, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns the actor system with master-worker supervision.
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "master" => masterActor,
            "worker1" => workerActor,
            "worker2" => workerActor,
            "worker3" => workerActor
        };
        let dependencies = #{
            DependsOn("worker1", "master").
            DependsOn("worker2", "master").
            DependsOn("worker3", "master").
        };
        let restartPolicy = #{
            // Start a non-resumably crashed actor.
            Start(x) :- NonResumablyCrashed(x).

            // Restart the master if one of its workers crashes.
            Restart("master") :- NonResumablyCrashed("worker1").
            Restart("master") :- NonResumablyCrashed("worker2").
            Restart("master") :- NonResumablyCrashed("worker3").
        };
        { actors = actors,
          startPolicy = ActorPolicy.emptyStartPolicy() <+> dependencies,
          shutdownPolicy = ActorPolicy.emptyShutdownPolicy() <+> dependencies,
          restartPolicy = restartPolicy
          | empty }
    }

    ///
    /// A master actor.
    ///
    pub def masterActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Master] Ready.");
                Channel.send(Ready.Ready, c);
                masterActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[Master] Stopped.");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(masterActor, "Unexpected message: ${msg}")
        }

    ///
    /// A worker actor.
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
            case Message.Msg("OHNO", _) =>
                println("[Worker] Crashed.");
                ActorResult.NonResumableCrash("WHAM!")
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(workerActor, "Unexpected message: ${msg}")
        }

}
