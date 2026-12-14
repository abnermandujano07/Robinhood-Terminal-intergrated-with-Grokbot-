# Desk rules

Sample operating rules for the Trading Desk. The server shows the three sections below.
Replace this file with your own rules; the terminal still will not place orders.

## Running rules

- Every ticket names one dated catalyst and why the trade exists.
- Size from the account snapshot on the desk. Refresh it when the card says STALE.
- Keep max risk on a new idea to a small slice of cash. The ticket form shows the percent.
- Options are limit orders around the mid. The desk does not use market orders for options.
- The terminal never places the order. The Portfolio Manager approves it. The assistant places it through the brokerage connector.

## Debit spread rules

- A spread is a limit order. The limit is the net debit or credit per share.
- On a debit, the premium paid is the max loss unless you override it.
- The two legs must differ by strike or expiry.

## Final profit-taking

- Write the stop and the target on the ticket before it is approved.
- Take the planned target into the event, or cut the position if the thesis breaks.
- Record the fill price on the ticket. Cancels and expirations stay on the same ticket.
