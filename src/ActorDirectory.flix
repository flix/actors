mod ActorDirectory {

    ///
    /// Returns an actor mailbox (blocking function).
    ///
    pub def getActor(s: ActorDirectory, name: String): Option[Mailbox] \ {Chan, NonDet} = {
        let RunningActorSystem.RunningActorSystem(sys) = s;
        let (replySender, replyReceiver) = Channel.unbuffered();
        Channel.send(SystemEvent.GetActor(name, replySender), sys);
        Channel.recv(replyReceiver)
    }

    ///
    /// Sends a message to an actor, given its name.
    ///
    pub def send(s: RunningActorSystem, actorName: String, msg: Message): Bool \ {Chan, NonDet} = {
        let RunningActorSystem.RunningActorSystem(sys) = s;
        let (replySender, replyReceiver) = Channel.unbuffered();
        Channel.send(SystemEvent.SendMessage(actorName, msg, replySender), sys);
        Channel.recv(replyReceiver)
    }

    ///
    /// Dynamically creates a new actor, given its parent name, its behavior, and category.
    ///
    pub def create(s: RunningActorSystem, parent: String, behavior: ActorBehavior, category: String): Mailbox \ {Chan, NonDet} = {
        let RunningActorSystem.RunningActorSystem(sys) = s;
        let (replySender, replyReceiver) = Channel.unbuffered();
        Channel.send(SystemEvent.CreateActor(parent, behavior, category, replySender), sys);
        Channel.recv(replyReceiver)
    }

}
