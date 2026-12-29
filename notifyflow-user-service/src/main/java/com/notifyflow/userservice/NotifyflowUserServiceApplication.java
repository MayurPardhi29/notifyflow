package com.notifyflow.userservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class NotifyflowUserServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(NotifyflowUserServiceApplication.class, args);
	}

}
