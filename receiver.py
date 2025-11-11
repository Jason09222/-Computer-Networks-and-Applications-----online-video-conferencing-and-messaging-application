import socket
import sys
import time
from dataclasses import dataclass
import threading


class Receiver:
    def __init__(self, sender_port, receiver_port, txt_file_received, max_win):
        self.sender_port = int(sender_port)
        self.receiver_port = int(receiver_port)
        self.txt_file_received = str(txt_file_received)
        self.max_win = int(max_win)

        # create the UPD socket
        self.receiverSocket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.senderAddr = ("127.0.0.1", self.sender_port)
        self.receiverAddr = ("127.0.0.1", self.receiver_port)
        self.receiverSocket.bind(self.receiverAddr)
        
        ### Variable used in the function
        self.data_Rec = 0 # record the original data received
        self.seg_Rec = 0 # record the original segments receievd
        self.Nums_Dup_Data_rec = 0 # record Dup seg receive
        self.Nums_Dup_ACK_sent = 0 # record Dup ACK send
        self.Sequo_list = [] # used to check whether receive the same Sequo segemen
        ###
        
        # Create the logging file for receiver
        receiverLogFile = open("receiver_log.txt", "w")
        receiverLogFile.close()
        # Create and empty the receiver file
        open(self.txt_file_received, "w").close()
        
        self.ACK_code = 1
        self.ACK_data = ''
        # wait for the message from sender
        self.Info_Sender = None
        while True:
            try:
                self.Info_Sender, _ = self.receiverSocket.recvfrom(1024)
            except BlockingIOError:
                exit(0)
            if self.Info_Sender:
                # decode the message
                self.decode_STP_from_sender(self.Info_Sender)
                
                if self.Type == 2:# SYN
                    # Time started
                    self.time_begin = time.time()
                    # write log####################################
                    self.write_log(2, self.time_begin-self.time_begin, self.Sequo, 0)
                    # encode the message
                    self.SYN_message = self.ACK_code.to_bytes(2, byteorder='big') + self.Sequo.to_bytes(2, byteorder='big') + self.ACK_data.encode()
                    # Send the ACK segment
                    self.receiverSocket.sendto(self.SYN_message, self.senderAddr)
                    self.SYN_Sequo = self.Sequo+1
                    # prevent the sequo > 65535
                    if self.SYN_Sequo > 65535:
                        self.SYN_Sequo = self.SYN_Sequo - 65535
                    # write log####################################
                    self.write_log(4, time.time()-self.time_begin, self.SYN_Sequo, 0)
                    continue
                elif self.Type == 0: # Data
                    # write log####################################
                    self.write_log(0, time.time()-self.time_begin, self.Sequo, len(self.Data))
                    #  encode the message
                    self.Data_message = self.ACK_code.to_bytes(2, byteorder='big') + self.Sequo.to_bytes(2, byteorder='big') + self.ACK_data.encode()
                    # Send the ACK segment
                    self.receiverSocket.sendto(self.Data_message, self.senderAddr)
                    # prevent the sequo > 65535
                    self.Data_Sequo = self.Sequo+len(self.Data)
                    if self.Data_Sequo > 65535:
                        self.Data_Sequo = self.Data_Sequo - 65535
                    # write log####################################
                    self.write_log(4, time.time()-self.time_begin, self.Data_Sequo, 0)
                    # To check whether received the same Sequo segment
                    if self.Sequo not in self.Sequo_list:
                        with open(self.txt_file_received, "a") as target:
                            target.write(self.Data)
                        self.data_Rec = self.data_Rec + len(self.Data)
                        self.seg_Rec = self.seg_Rec + 1
                    else: # Dup Data
                        self.Nums_Dup_Data_rec = self.Nums_Dup_Data_rec + 1
                    self.Sequo_list.append(self.Sequo)
                else: # 3,FIN
                    # write log####################################
                    self.write_log(3, time.time()-self.time_begin, self.Sequo, 0)
                    self.FIN_message = self.ACK_code.to_bytes(2, byteorder='big') + self.Sequo.to_bytes(2, byteorder='big') + self.ACK_data.encode()
                    # Send the ACK segment
                    self.receiverSocket.sendto(self.FIN_message, self.senderAddr)
                    # prevent the sequo > 65535
                    self.FIN_Sequo = self.Sequo+1
                    if self.FIN_Sequo > 65535:
                        self.FIN_Sequo = self.FIN_Sequo - 65535
                    # write log####################################
                    self.write_log(4, time.time()-self.time_begin, self.FIN_Sequo, 0)
                    break
        # write the summary to the receiver log
        self.write_log_after_end(self.data_Rec, self.seg_Rec, self.Nums_Dup_Data_rec, self.Nums_Dup_ACK_sent)       
        self.receiverSocket.close()

    # Function to write the types of segments received to the receiver log file
    def write_log(self, type, time, sequo, data_size):
        with open ("receiver_log.txt", "a") as log_file:
            if type == 2: # rcv SYN
                log_file.write(f"rcv\t  {time*1000:.2f}\t\tSYN \t{sequo}\t{data_size}\n")
            elif type == 0: # rcv Data
                log_file.write(f"rcv\t  {time*1000:.2f}\t\tDATA\t{sequo}\t{data_size}\n")
            elif type == 3: # rcv FIN
                log_file.write(f"rcv\t  {time*1000:.2f}\t\tFIN \t{sequo}\t{data_size}\n")
            elif type == 4: # snd ACK
                log_file.write(f"snd\t  {time*1000:.2f}\t\tACK \t{sequo}\t{data_size}\n")
                # other case

    # Function to write the summary to the receiver log file
    def write_log_after_end(self, lenacked, segNums, Dupack, Ack_drop):
        with open ("receiver_log.txt", "a") as log_file:
            log_file.write("############### Summery ###############\n")
            log_file.write(f"Original data received: \t    {lenacked}\n")
            log_file.write(f"Original segments received: \t{segNums}\n")
            log_file.write(f"Dup data segments received: \t{Dupack}\n")
            log_file.write(f"Dup ack segments sent: \t\t    {Ack_drop}\n")
      
    # Function to decode the segemnt receievd      
    def decode_STP_from_sender(self, STP_message):
        self.Type = int.from_bytes(STP_message[0:2], byteorder='big')
                #print(self.Type)
        self.Sequo = int.from_bytes(STP_message[2:4], byteorder='big')
        self.Data = STP_message[4:].decode()
  
if __name__ == '__main__':
    # Extract the message from the receiver command line
    sender_port = sys.argv[2] 
    receiver_port = sys.argv[1]
    txt_file_received = sys.argv[3]
    max_win = sys.argv[4]
    # Create the instance
    receiver = Receiver(sender_port, receiver_port, txt_file_received, max_win)
