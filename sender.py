import random
import socket
import sys
import time
from dataclasses import dataclass
import threading


class Sender:
    def __init__(self, sender_port, receiver_port, txt_file_to_send, max_win, rto, flp, rlp):
        self.sender_port = int(sender_port)
        self.receiver_port = int(receiver_port)
        self.txt_file_to_send = str(txt_file_to_send)
        self.max_win = int(max_win)
        self.rto = int(rto)
        self.flp = float(flp)
        self.rlp = float(rlp)
       
        # create the UPD socket
        self.senderSocket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        
        self.senderAddr = ("127.0.0.1", self.sender_port)
        self.receiverAddr = ("127.0.0.1", self.receiver_port)
        self.senderSocket.bind(self.senderAddr)
        
        # generate the ISN
        self.ISN = random.randint(1, 2**16-1)
        self.Curr_seq = self.ISN

        # Create the logging file for sender
        senderLogFile = open("sender_log.txt", "w")
        senderLogFile.close()
        
        ### variable
        self.segments_sent = 0
        self.senderFile_Size = 0
        self.drop_count = 0
        self.count = 0
        self.send_SYN = False
        self.rec_duplicate_Seq = 70000
        self.Nums_Retransmit_Seg = 0
        self.Nums_Duplicate_ACK = 0
        self.Nums_Segment_Drop = 0
        self.Nums_ACK_Drop = 0
        self.num_timeout = 0
        ###
        
        # STP SYN segment : type(2: 2 Bytes) - sequo(2 Bytes) - Data(2 Bytes)
        # Send SYN at first
        # Create the SYN STP Segment first
        self.SYN_code = 2
        self.Data_code = 0
        self.FIN_code = 3
        self.SYN_data = ''
        self.FIN_data = ''
        # enocde the message to send to the receiver
        self.SYN_message = self.SYN_code.to_bytes(2, byteorder='big') + self.ISN.to_bytes(2, byteorder='big') + self.SYN_data.encode()
        
        self.SYN_ACK = None
        # Set the timeout interval, which is rto/1000
        self.senderSocket.settimeout(self.rto/1000)
        while True:
            try:
                # self.random_drop to decide whether drop the snd segement
                self.random_drop = random.uniform(0, 1)
                if self.random_drop >= self.flp: # do not drop
                    # send SYN to receiver
                    self.senderSocket.sendto(self.SYN_message, self.receiverAddr)
                    # need to check whether is first time snd, becasue the timmer start when first snd/drp.
                    if self.drop_count == 0:
                        self.count = self.count + 1
                        if self.send_SYN == False:
                            self.time_begin = time.time()
                        self.send_SYN = True
                        self.write_log(self.SYN_code, time.time()-self.time_begin, self.ISN, 0)
                    else: # not the first time, no need to start the timmer
                        self.write_log(self.SYN_code, time.time()-self.time_begin, self.ISN, 0)
                        # write logging#####################################
                else:
                    #drop
                    #print("Enter")
                    if self.drop_count == 0:
                        self.time_begin = time.time()
                    # write logging#####################################
                    self.write_log(6, time.time()-self.time_begin, self.ISN, 0)
                    # update the drop count
                    self.drop_count = self.drop_count+1
                
                # receive the ACK from the receiver
                self.SYN_ACK, _ = self.senderSocket.recvfrom(1024)
                #print("Received ACK")
                self.Drop_ACKs = random.uniform(0, 1)
                if self.SYN_ACK and self.Drop_ACKs >= self.rlp: # not drop the ACK
                    self.Curr_seq = self.Curr_seq + 1
                    # prevent the Sequo > 65535
                    if self.Curr_seq > 65535:
                        self.Curr_seq = self.Curr_seq - 65535
                    self.write_log(5, time.time()-self.time_begin, self.Curr_seq, 0)
                    # write logging#####################################
                    break
                elif self.SYN_ACK and self.Drop_ACKs < self.rlp: # Drop the ACK
                    # Drop ACK
                    self.write_log(9, time.time()-self.time_begin, self.Curr_seq, 0)
                    
            except socket.timeout:
                self.num_timeout = self.num_timeout+1
 
        
        # Now can send the data
        self.is_drop = False
        self.Data_ACK = None
        self.Data_resend = False
        # read from the target file
        with open(self.txt_file_to_send, "r") as senderFile:
            while True:
                # if not retransmit the data, enter
                if self.is_drop == False and self.Data_resend == False:
                    self.MSS_Data = senderFile.read(1000)
                if not self.MSS_Data:
                # File has been read to end
                    break
                else:
                    try:
                        while True:
                            if self.Data_resend == True: # retransmit the data
                                # send data to the reciever
                                self.senderSocket.sendto(self.Data_message, self.receiverAddr)
                                self.write_log(0, time.time()-self.time_begin, self.rec_duplicate_Seq, len(self.MSS_Data))
                                # update the status
                                self.is_drop = False
                                self.Data_resend = False
                                break
                            else:
                                # decide whether drop the segment
                                if random.uniform(0, 1) >= self.flp: # send data
                                    # update the information and encode the meesage send to the receiver
                                    self.senderFile_Size = self.senderFile_Size + len(self.MSS_Data)
                                    self.segments_sent = self.segments_sent + 1
                                    self.Data_message = self.Data_code.to_bytes(2, byteorder='big') + self.Curr_seq.to_bytes(2, byteorder='big') + self.MSS_Data.encode()
                                    self.senderSocket.sendto(self.Data_message, self.receiverAddr)
                                    self.write_log(0, time.time()-self.time_begin, self.Curr_seq, len(self.MSS_Data))
                                    # record the Curr_seq
                                    self.rec_duplicate_Seq = self.Curr_seq
                                    self.Curr_seq = self.Curr_seq + len(self.MSS_Data)
                                    # prevent the Sequo > 65535
                                    if self.Curr_seq > 65535:
                                        self.Curr_seq = self.Curr_seq - 65535
                                    self.is_drop = False
                                    self.Data_resend = False
                                    break
                                # try    
                                else: # drop data
                                    self.write_log(7, time.time()-self.time_begin, self.Curr_seq, len(self.MSS_Data))
                                    self.is_drop = True
                                    self.Nums_Retransmit_Seg = self.Nums_Retransmit_Seg + 1
                                    self.Nums_Segment_Drop = self.Nums_Segment_Drop + 1
                                break
                        # wait for receive the response    
                        self.Data_ACK, _ = self.senderSocket.recvfrom(1024)
                        # decide whether drop the ACK
                        self.Drop_Data_ACKs = random.uniform(0, 1)
                        if self.Data_ACK and self.is_drop == False and self.Drop_Data_ACKs >= self.rlp: # Received and not drop ACK
                            self.Data_resend = False
                            self.write_log(5, time.time()-self.time_begin, self.Curr_seq, 0)
                        elif self.Data_ACK and self.is_drop == False and self.Drop_Data_ACKs < self.rlp: # Received but drop ACK
                            self.Data_resend = True
                            self.write_log(9, time.time()-self.time_begin, self.Curr_seq, 0)
                            self.Nums_Retransmit_Seg = self.Nums_Retransmit_Seg + 1
                            self.Nums_ACK_Drop = self.Nums_ACK_Drop + 1

                    except socket.timeout:
                        self.num_timeout = self.num_timeout+1
                    

                    
        # Send FIN
        self.Data_FIN = None
        while True:
            try:
                if random.uniform(0, 1) >= self.flp: # send FIN
                    self.FIN_message = self.FIN_code.to_bytes(2, byteorder='big') + self.Curr_seq.to_bytes(2, byteorder='big') + self.FIN_data.encode()
                    self.senderSocket.sendto(self.FIN_message, self.receiverAddr)
                    # write log###################
                    self.write_log(1, time.time()-self.time_begin, self.Curr_seq, 0)
                    
                else: # drop FIN
                    #print("Drop FIN")
                    self.write_log(8, time.time()-self.time_begin, self.Curr_seq, 0)

                self.Data_FIN, _ = self.senderSocket.recvfrom(1024)  
                # write log###################
                          
            except socket.timeout:
                self.num_timeout = self.num_timeout+1
            # decide whether drop the ACK
            self.Drop_FIN_ACKs = random.uniform(0, 1)
            if self.Data_FIN and self.Drop_FIN_ACKs >= self.rlp: # not drop the FIN ACK
                #print("receive ACK FIN")
                self.write_log(5, time.time()-self.time_begin, self.Curr_seq+1, 0)
                break
            elif self.Data_FIN and self.Drop_FIN_ACKs < self.rlp: # Drop the FIN ACK
                self.write_log(9, time.time()-self.time_begin, self.Curr_seq, 0)
                #self.Nums_Retransmit_Seg = self.Nums_Retransmit_Seg + 1
                #print("Drop the FIN ACK")
        
        
        # write the end log
        self.write_log_after_end(self.senderFile_Size, self.segments_sent, self.Nums_Retransmit_Seg, self.Nums_Duplicate_ACK, self.Nums_Segment_Drop, self.Nums_ACK_Drop)
        # Close the connection
        self.senderSocket.close()

    # function to write the operations of sender to the sender log file 
    def write_log(self, type, time, sequo, data_size):
        with open ("sender_log.txt", "a") as log_file:
            if type == 2: # snd SYN
                log_file.write(f"snd\t  {time*1000:.2f}\t\tSYN \t{sequo}\t{data_size}\n")
            elif type == 0: # snd Data
                log_file.write(f"snd\t  {time*1000:.2f}\t\tDATA\t{sequo}\t{data_size}\n")
            elif type == 1: # snd FIN
                log_file.write(f"snd\t  {time*1000:.2f}\t\tFIN \t{sequo}\t{data_size}\n")
            elif type == 5: # rcv ACK
                log_file.write(f"rcv\t  {time*1000:.2f}\t\tACK \t{sequo}\t{data_size}\n")
            elif type == 6: # drp SYN
                log_file.write(f"drp\t  {time*1000:.2f}\t\tSYN \t{sequo}\t{data_size}\n")
            elif type == 7: # drp Data
                log_file.write(f"drp\t  {time*1000:.2f}\t\tDATA\t{sequo}\t{data_size}\n")
            elif type == 8: # drp FIN
                log_file.write(f"drp\t  {time*1000:.2f}\t\tFIN \t{sequo}\t{data_size}\n")
            elif type == 9: # drp ACK
                log_file.write(f"drp\t  {time*1000:.2f}\t\tACK \t{sequo}\t{data_size}\n")
                # other case
    
    # function to write the summary to the sender log file       
    def write_log_after_end(self, lenacked, segNums, retranSegnum, Dupack, dataDrop, Ack_drop):
        with open ("sender_log.txt", "a") as log_file:
            log_file.write("############### Summery ###############\n")
            log_file.write(f"Original data sent: \t\t    {lenacked}\n")
            log_file.write(f"Original data acked: \t\t    {lenacked}\n")
            log_file.write(f"Original segments sent: \t\t{segNums}\n")
            log_file.write(f"Retransmitted segments: \t\t{retranSegnum}\n")
            log_file.write(f"Dup acks received: \t\t\t\t{Dupack}\n")
            log_file.write(f"Data segements dropped: \t\t{dataDrop}\n")
            log_file.write(f"ACK segments dropped: \t\t\t{Ack_drop}\n")
    
    
if __name__ == '__main__':
    # Get the data from the sender type in terminal
    sender_port = sys.argv[1] 
    receiver_port = sys.argv[2]
    txt_file_to_send = sys.argv[3]
    max_win = sys.argv[4]
    rto = sys.argv[5]
    flp = sys.argv[6]
    rlp = sys.argv[7]
    
    # Create the instance
    sender = Sender(sender_port, receiver_port, txt_file_to_send, max_win, rto, flp, rlp)
