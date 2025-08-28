import serial
import time
import threading

# Serial port configuration
SERIAL_PORT = '/dev/ttyUSB0'
BAUD_RATE = 300  # Use 9600 for ICT/NV10 model

# Constants (from bv20.h)
BV20_ACCEPT_ESCROW = 172
BV20_ENABLE_ESCROW_MODE = 170
BV20_DISABLE_ESCROW_MODE = 171
BV20_ENABLE_ALL = 184
BV20_DISABLE_ALL = 185
ICT_RECEIVE = 0x02
ICT_REJECT = 0x0F
ICT_STACKING = 0x10
ICT_BILL_REJECT = 0x29

# Denomination bits
Rs5, Rs10, Rs20, Rs50, Rs100, Rs200, Rs500, Rs2k = range(8)


class BV30:
    def __init__(self, denomination_en=0xFF):
        self.ser = serial.Serial(SERIAL_PORT, BAUD_RATE, timeout=0.1)
        time.sleep(0.1)
        self.denomination_en = denomination_en
        self.credit = 0
        self.unstacked_credit = 0
        self.running = True

    def write_cmd(self, cmd):
        self.ser.write(bytes([cmd]))

    def init(self):
        self.write_cmd(BV20_ENABLE_ESCROW_MODE)
        print("BV30: Escrow Mode Enabled")

    def enable(self):
        self.write_cmd(BV20_ENABLE_ALL)

    def disable(self):
        self.write_cmd(BV20_DISABLE_ALL)

    def validate_escrow(self):
        self.write_cmd(BV20_ACCEPT_ESCROW)
        start = time.time()
        while time.time() - start < 10:
            if self.ser.in_waiting >= 2:
                a = self.ser.read(1)[0]
                if a == BV20_ACCEPT_ESCROW:
                    return self.ser.read(1)[0]
        self.write_cmd(BV20_ENABLE_ESCROW_MODE)
        return BV20_DISABLE_ESCROW_MODE

    def process_bill(self, r):
        if r in [0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x47, 0x48]:
            values = {
                0x40: (Rs5, 5),
                0x41: (Rs10, 10),
                0x42: (Rs20, 20),
                0x43: (Rs50, 50),
                0x44: (Rs100, 100),
                0x48: (Rs200, 200),
                0x45: (Rs500, 500),
                0x47: (Rs2k, 2000),
            }
            bit, value = values[r]
            if self.denomination_en & (1 << bit):
                self.unstacked_credit += value
                self.write_cmd(ICT_RECEIVE)
            else:
                self.write_cmd(ICT_REJECT)
        elif r == ICT_STACKING:
            self.credit += self.unstacked_credit
            print(f"Credit accepted: ₹{self.credit}")
            self.unstacked_credit = 0
        elif r == ICT_BILL_REJECT:
            print("Bill rejected")
            self.unstacked_credit = 0
        else:
            self.write_cmd(ICT_REJECT)

    def monitor(self):
        while self.running:
            if self.ser.in_waiting > 0:
                r = self.ser.read(1)[0]
                print(f"Received byte: {hex(r)}")
                self.process_bill(r)
            time.sleep(0.1)

    def stop(self):
        self.running = False
        self.ser.close()


if __name__ == "__main__":
    bv = BV30(denomination_en=0xFF)  # enable all denominations
    bv.init()
    bv.enable()
    try:
        thread = threading.Thread(target=bv.monitor)
        thread.start()
        input("Press Enter to stop...\n")
    finally:
        bv.stop()