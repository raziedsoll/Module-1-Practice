package org.aldorion.module4practice;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class Module4PracticeApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(Module4PracticeApplication.class)
                .profiles("cdc")
                .run(args);
    }
}
