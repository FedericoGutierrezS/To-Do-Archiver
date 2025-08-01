package dev.sarim;


import org.apache.activemq.ActiveMQConnectionFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;

import dev.sarim.Data.TaskService;
import dev.sarim.Task.Task;
import dev.sarim.Task.TaskState;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
@Configuration
@ComponentScan("dev.sarim.Config")
@ComponentScan("dev.sarim.Data")
public class Main {
	
	public static void main(String[] args) {
		ApplicationContext appContext = new AnnotationConfigApplicationContext(Main.class);
		ActiveMQConnectionFactory connectionFactory = appContext.getBean(ActiveMQConnectionFactory.class);
		TaskService taskService = appContext.getBean(TaskService.class);
		Connection queueConn = null;
		Session session = null;
		TextMessage msg = null;
		MessageConsumer consumer = null;
		try {
			queueConn = connectionFactory.createConnection();
			queueConn.start();
			session = queueConn.createSession(false, Session.AUTO_ACKNOWLEDGE);
		} catch (JMSException e) {
			System.err.println("Connection to the ActiveMQ queue failed");
			e.printStackTrace();
		}
		try {
			Destination destination = session.createQueue("taskArchive");
			consumer = session.createConsumer(destination);
			
		} catch (JMSException e) {
			System.err.println("Failed to create the queue");
			e.printStackTrace();
		}
		while(true) {
			try {
				msg = (TextMessage) consumer.receive();
			} catch (JMSException e) {
				System.err.println("Failed to recieve the message");
				e.printStackTrace();
			}
			try {
				Task toArchive = new Task(msg.getText(), TaskState.CLOSED);
				taskService.saveTask(toArchive);
			} catch (Exception e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
		}
		
		
	}

}
