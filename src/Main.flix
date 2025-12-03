// The main entry point.
def main(): Unit \ {Chan, NonDet, IO} = {
    println("=== Running HelloWorld Example ===");
    HelloWorld.runExample();
    println("");

    println("=== Running PingPong Example ===");
    PingPong.runExample();
    println("");

    println("=== Running Counter Example ===");
    Counter.runExample();
    println("");

    println("=== Running Become Example ===");
    Become.runExample();
    println("");

    println("=== Running Countdown Example ===");
    Countdown.runExample();
    println("");

    println("=== Running LoadBalancer Example ===");
    LoadBalancer.runExample();
    println("");

    println("=== Running Composition Example ===");
    Composition.runExample();
    println("");

    println("=== Running Nesting Example ===");
    Nesting.runExample();
    println("");

    println("=== Running RestartOnce Example ===");
    RestartOnce.runExample();
    println("");

    println("=== Running RestartOncePer5Min Example ===");
    RestartOncePer5Min.runExample();
    println("");

    println("=== Running RestartAndStop Example ===");
    RestartAndStop.runExample();
    println("");

    println("=== Running RestartParent Example ===");
    RestartParent.runExample();
    println("");

    println("=== Running StartupAndShutdown Example ===");
    StartupAndShutdown.runExample();
    println("");

    println("=== All examples completed ===")
}
