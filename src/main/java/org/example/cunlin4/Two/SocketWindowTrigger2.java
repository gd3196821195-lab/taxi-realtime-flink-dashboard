package org.example.cunlin4.Two;

import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Random;

public class SocketWindowTrigger2 {

    public static void main(String[] args) throws Exception {
        int port = 9999;
        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("Socket 数据服务已启动，端口: " + port);
        System.out.println("等待 Flink 程序连接...");

        Socket socket = serverSocket.accept();
        System.out.println("Flink 已连接: " + socket.getInetAddress());

        PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream()), true);
        Random random = new Random();

        int orderId = 1;

        // 改成数字型商品ID，和 dim_product 对应
        int[] itemIds = {1401, 1402, 1403, 1404, 1405, 1406, 1407};

        while (true) {
            int itemId = itemIds[random.nextInt(itemIds.length)];
            double price = 100 + random.nextInt(9000) + random.nextDouble();
            price = Math.round(price * 100.0) / 100.0;

            long now = System.currentTimeMillis();

            // 模拟乱序
            long disorder = random.nextInt(3001);
            long eventTime = now - disorder;

            int currentOrderId;
            if (orderId % 5 == 0) {
                currentOrderId = 2;   // 用于测试立即触发
            } else {
                currentOrderId = orderId;
            }

            String line = currentOrderId + "," + itemId + "," + price + "," + eventTime;
            out.println(line);
            System.out.println("发送数据: " + line);

            orderId++;
            Thread.sleep(1000);
        }
    }
}