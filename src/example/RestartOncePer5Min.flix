///
/// An actor system with an actor that crashes and is allowed to restart
/// only if it hasn't crashed recently (within the last second for demo purposes).
///
mod RestartOncePer5Min {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait for the actor to crash and potentially restart
            let _ = Channel.recv(Channel.timeout(500, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns an actor system with one unstable actor and a restart policy
    /// that only allows restarts if the actor hasn't crashed in the last second.
    ///
    /// State codes for Log: Running=1, NonResumablyCrashed=4
    /// Clock provides the current timestamp
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "unstable" => unstableActor
        };
        let restartPolicy = #{
            // Compute the actors that have non-resumably crashed in the last second.
            // In the original this was 5 minutes, but for demo purposes we use 1 second.
            // Log uses Int32 state codes: Running=1, NonResumablyCrashed=4
            // Clock(now) gives the current timestamp
            // Check if the crash was within 1000ms (1 second)
            Blocked(x) :-
                Log(x, 1, 4, timestamp),
                Clock(now),
                if ((now - timestamp) < 1000i64).

            // Restart non-resumably crashed actors that haven't crashed recently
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
