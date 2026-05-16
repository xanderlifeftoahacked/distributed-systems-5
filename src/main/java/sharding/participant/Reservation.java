package sharding.participant;

public class Reservation {
    public final String txId;
    public final String account;
    public final long amount;

    public Reservation(String txId, String account, long amount) {
        this.txId = txId;
        this.account = account;
        this.amount = amount;
    }
}

