package cn.grandtheory.lattice.server.service.config;

import cn.grandtheory.lattice.server.service.application.CommandService;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class CommandSweeper {
    private final CommandService commands;

    public CommandSweeper(CommandService commands) {
        this.commands = commands;
    }

    @Scheduled(fixedDelayString = "${lattice.command-sweep-ms:1000}")
    public void sweep() {
        commands.sweepExpired();
    }
}
