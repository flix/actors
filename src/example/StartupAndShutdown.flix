///
/// An example that demonstrates how actors can be started and stopped in an orderly fashion
/// based on their dependency relationships.
///
mod StartupAndShutdown {

    ///
    /// The main entry point of the actor system.
    ///
    pub def runExample(): Unit \ {Chan, NonDet, IO} =
        ActorSystem.withActorSystem(system(), _sys -> {
            // Wait for all actors to start in order
            let _ = Channel.recv(Channel.timeout(200, TimeUnit.Milliseconds));
            ()
        })

    ///
    /// Returns the actor system with complex dependencies.
    /// Actors are started in dependency order (leaf dependencies first).
    /// Actors are stopped in reverse dependency order (dependents first).
    ///
    pub def system(): ActorSystem = {
        let empty = ActorSystem.empty();
        let actors = Map#{
            "authenticationActor" => authenticationActor,
            "databaseActor" => databaseActor,
            "loadBalanceActor" => loadBalanceActor,
            "webworker1" => webWorkerActor,
            "webworker2" => webWorkerActor,
            "webworker3" => webWorkerActor,
            "loggingActor" => loggingActor
        };
        // The actors are started and stopped according to their dependencies.
        // Start order: loggingActor -> databaseActor -> authenticationActor -> loadBalanceActor -> webworkers
        // Stop order: webworkers -> loadBalanceActor -> authenticationActor -> databaseActor -> loggingActor
        let dependencies = #{
            DependsOn("databaseActor", "loggingActor").

            DependsOn("authenticationActor", "databaseActor").
            DependsOn("authenticationActor", "loggingActor").

            DependsOn("loadBalanceActor", "authenticationActor").
            DependsOn("loadBalanceActor", "databaseActor").
            DependsOn("loadBalanceActor", "loggingActor").

            DependsOn("webworker1", "loadBalanceActor").
            DependsOn("webworker2", "loadBalanceActor").
            DependsOn("webworker3", "loadBalanceActor").
        };
        { actors = actors,
          startPolicy = ActorPolicy.emptyStartPolicy() <+> dependencies,
          shutdownPolicy = ActorPolicy.emptyShutdownPolicy() <+> dependencies
          | empty }
    }

    ///
    /// An authentication actor.
    ///
    pub def authenticationActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Authentication] Ready.");
                Channel.send(Ready.Ready, c);
                authenticationActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[Authentication] Stopped.");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(authenticationActor, "Unexpected message: ${msg}")
        }

    ///
    /// A database actor.
    ///
    pub def databaseActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Database] Ready.");
                Channel.send(Ready.Ready, c);
                databaseActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[Database] Stopped.");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(databaseActor, "Unexpected message: ${msg}")
        }

    ///
    /// A load balance actor.
    ///
    pub def loadBalanceActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[LoadBalance] Ready.");
                Channel.send(Ready.Ready, c);
                loadBalanceActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[LoadBalance] Stopped.");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(loadBalanceActor, "Unexpected message: ${msg}")
        }

    ///
    /// A web worker actor.
    ///
    pub def webWorkerActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[WebWorker] Ready.");
                Channel.send(Ready.Ready, c);
                webWorkerActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[WebWorker] Stopped.");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(webWorkerActor, "Unexpected message: ${msg}")
        }

    ///
    /// A logging actor.
    ///
    pub def loggingActor(dir: ActorDirectory, receiver: Receiver[Message], mailbox: Mailbox): ActorResult[String] \ {Chan, NonDet, IO} =
        match Channel.recv(receiver) {
            case Message.Start(c) =>
                println("[Logging] Ready.");
                Channel.send(Ready.Ready, c);
                loggingActor(dir, receiver, mailbox)
            case Message.Stop =>
                println("[Logging] Stopped.");
                ActorResult.Done
            case Message.Msg(msg, _) => ActorResult.ResumableCrash(loggingActor, "Unexpected message: ${msg}")
        }

}
