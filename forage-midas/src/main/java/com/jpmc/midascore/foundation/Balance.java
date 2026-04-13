package com.jpmc.midascore.foundation;

public class Balance {
    private float amount;

    public Balance() {}  // ADD THIS

    public Balance(float amount) {
        this.amount = amount;
    }

    public float getAmount() {
        return amount;
    }

    public void setAmount(float amount) {  // ADD THIS too
        this.amount = amount;
    }

   @Override
public String toString() {
return "Balance {amount=" + amount + "}";
}

}