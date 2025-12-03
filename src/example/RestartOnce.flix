///
/// An actor system with an actor that crashes and is allowed to restart once.
/// If it crashes a second time, it stays crashed (blocked from restarting).
///
mod RestartOnce {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait for the actor to crash, restart, and crash again
            let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with one unstable actor and a restart policy
    /// that only allows one restart.
    ///
    /// State codes for Log: Running=1, NonResumablyCrashed=4
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "unstable" => unstableActor
        };
        let restartPolicy = #{
            // Compute the actors that have non-resumably crashed more than once.
            // Log uses Int32 state codes: Running=1, NonResumablyCrashed=4
            Blocked(x) :-
                Log(x, 1, 4, time1),
                Log(x, 1, 4, time2),
                if (time1 != time2).

            // Restart non-resumably crashed actors that haven't crashed twice
            Start(x) :- NonResumablyCrashed(x), not Blocked(x).
        };
        { actors = actors, restartPolicy = restartPolicy | empty }
    }

    ///
    /// An actor that explodes immediately after starting.
    ///
    pub def unstableActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Unstable] Ready...");
                Channel.send(Ready.Ready, c);
                // Immediately send ourselves a message to crash
                Channel.send(Message.Msg("KABOOM", mailbox), mailbox);
                unstableActor(dir, receiver, mailbox)
            case Message.Stop => ActorResult.Done
            case Message.Msg("KABOOM", _) =>
                println("[Unstable] Kaboom!");
                ActorResult.NonResumableCrash("WHAM!")
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(unstableActor, "Unexpected message: ${msg}")
        }

}
