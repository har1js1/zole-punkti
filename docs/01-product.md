# Product

Zole punkti is a scoreboard for live Zole tournaments and for a game on one device. The UI is Latvian. People use it on phones at the table and on a TV for the standings.

## People

- **Player** joins with the shared tournament password, picks a table, enters the points for a hand.
- **Host (rīkotājs)** has a second password. They create the tournament, change seating and rules, run the timer, correct a hand, export Excel, archive, or delete.
- **Admin** uses `ADMIN_PASSWORD` on the server to open any active tournament as host.

## What a session can do

- Several tournaments at once, each with its own passwords.
- Tables of 3 or 4. Seating for the next round follows big points, then the small-point balance.
- Round limits by count, by time, or both. After the clock hits zero, one more entry is still allowed, and a missed hand can still be added.
- Dealer and seat order stay in sync across devices.
- Leaderboard for the room, per round, and per table.
- Statistics (how often each contract was played) and a chart.
- Finish into history, then view, restore, or delete that archive.
- Excel download built in the browser.
- Solo scoring stored only on this device, including a two-player student game. A solo table can be shared as a text code (copy or the phone share sheet) and pasted into another device's solo screen, or into Create tournament. Imported hands become round 1 and the tournament starts with round 2.

## Out of scope

Playing the cards in the browser. This app only records points and runs the tournament.
