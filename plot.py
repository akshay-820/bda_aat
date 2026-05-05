import matplotlib
matplotlib.use('TkAgg')

import pandas as pd
import matplotlib.pyplot as plt
import time

plt.ion()

while True:
    try:
        df = pd.read_csv("data.csv")

        plt.clf()
        plt.bar(df['category'], df['avg_amount'])
        plt.xlabel("Category")
        plt.ylabel("Avg Amount")
        plt.title("Transaction Analysis")

        plt.pause(2)

    except:
        print("Waiting for data...")

    time.sleep(2)