# Project Tasks

## Top Priority

- [ ] Maybe new Stratagy Smart2 with special candle setup
    - [ ] Hammer
    - [ ] Bullish Engulfing
    - [ ] Morning Star
    - [ ] Bullish Harami
    - [ ] Doji
    - [ ] Inverted Hummer
- [ ] Node can reboot ocasionally - restore after reboot
- [X] ~~*Monthly Performance API*~~ [2026-12-23]
- [X] ~~*Remove Update SL API*~~ [2026-12-22]
- [X] ~~*Return back locking at 6 candles*~~ [2026-12-22]
- [X] ~~*Ability to choose stratagy - smart or classic*~~ [2026-12-16]
- [X] ~~*Update SL button*~~ [2026-12-15]
- [X] ~~*Change to 15 losses*~~ [2026-12-12]
- [X] ~~*Show only filled trades option*~~ [2026-12-12]
- [X] ~~*OS Crossunder as an exit signal*~~ [2026-12-08]
- [X] ~~*Send x2, x3, x4 etc. messages to Telegram*~~ [2026-12-03]
- [X] ~~*Check that we close the trade on os_crossunder*~~ [2026-12-02]
- [X] ~~*Check that we take profit ob_crossover*~~ [2026-12-02]
- [ ] Edge-trader: New arch
  - [X] ~~*Run virtual node locally*~~ [2026-09-18]
  - [X] ~~*Run real node locally*~~ [2026-09-18]
  - [X] ~~*Remove SecretManager and env from the nodes, retest locally*~~ [2026-09-21]
  - [X] ~~*Remove old files*~~ [2026-09-21]
  - [X] ~~*Build and Run api server locally*~~ [2026-09-21]
  - [X] ~~*Test and debug /health endpoint locally*~~ [2026-09-21]
  - [X] ~~*Update the EDR table*~~ [2026-09-21]
  - [X] ~~*Test and debug /balance/virtual endpoint locally*~~ [2026-09-22]
  - [X] ~~*Test and debug /balance/mainnet endpoint locally*~~ [2026-09-22]
  - [X] ~~*Test and debug /active_trades endpoint locally*~~ [2026-09-22]
  - [X] ~~*Build all packages in CI/CD and remove old packages*~~ [2026-09-22]
  - [X] ~~*Proceed with CI/CD pipeline*~~ [2026-09-22]
  - [X] ~~*CI/CD: Test health*~~ [2026-09-23]
  - [X] ~~*CI/CD: Test balances*~~ [2026-09-23]
  - [X] ~~*Correct ER diagram*~~ [2026-09-24]
  - [X] ~~*CI/CD: Test open and close*~~ [2026-09-26]
  - [X] ~~*Check all other TODOs*~~ [2026-09-26]
  - [X] ~~*CI/CD: Create Testing Infra (test queues and SNS filter)*~~ [2026-09-27]
  - [X] ~~*Deploy an EdgeTrader backend*~~ [2026-10-03]
    - [X] ~~*Explain how Gateway API work*~~ [2026-09-29]
    - [X] ~~*Watchtower - find and alternative*~~ [2026-09-29]
    - [X] ~~*Check how containers will be provisioned (ECS)*~~ [2026-09-29]
  - [ ] Integrate Telegram Lambda
  - [ ] Integrate Google Sheet Lambda
  - [ ] CI/CD: Develop new manually triggered test for full cycle trade
  - [ ] CI/CD: Sending Multiple Duplicates
  - [ ] CI/CD: Open and Close Multiple Trades
- [ ] Edge-trader: Add position sizing to the backend
  - [X] ~~*Update ER diagram*~~ [2026-08-28]
  - [X] ~~*Remove size from SQS processing*~~ [2026-08-28]
  - [X] ~~*Remove size from the tests*~~ [2026-08-28]
  - [ ] Unit tests for getting balance (via api)
  - [ ] API to set/get trades_config (with tests)
- [ ] Edge-trader: virtual mode should from the message
  - [ ] Combine all modes together in EDGETrader.py
  - [ ] Remove mode variable from deploy
  - [ ] Remove mode variable from tests
  - [ ] Add mode to event sourcing
  - [ ] Add api for setting the mode
  - [ ] Process SQS according to the mode
  - [ ] Fix balance tests
  - [ ] Update ER files
  - [ ] Virtual balance should be from config table
- [ ] Small dashboard for showing current trades state
- [ ] Edge-trader: Check open and close locally for multiple trades
- [ ] Edge-trader: Add open and close for multiple trades in CI/CD
- [ ] Edge-trader: endpoint to read all the history
- [ ] Edge-trader: All the state machine stransitions do there job
- [ ] Edge-trader: I want another postgres table the same as google sheet for closed trades
- [ ] Edge-trader: Separate insert function for each event
- [ ] Edge-trader: Solve missing SQS messages
- [ ] Edge-trader: Redesign new main flow and Integration path with message broker
- [ ] Edge-trader: Implement new main flow
- [ ] Edge-trader: Push messages when get new signal (in java app)
- [ ] Edge-trader: Do tests in all 4 modes
- [ ] Edge-trader: Lambda for telegram
- [ ] Edge-trader: Lambda for google sheets
- [ ] Show crossovers on the chart
- [ ] Monitor Several pairs at once
- [ ] Improve RSI to MLMI
- [ ] Add Supertrend
- [ ] Add Volume
- [ ] Improve volume for Z-Score
- [ ] Old outdated sl, ep, tp - price <= sl, price >= tp
- [ ] Two different orders if price <= ep and price>=ep
- [ ] Edge-trader: Correct SM and Flow Diagrams
- [X] ~~*Edge-trader: Fix close error*~~ [2026-08-27]
- [X] ~~*Edge-trader: Add open and close in CI/CD*~~ [2026-08-27]
- [X] ~~*Edge-trader: Check open and close locally*~~ [2026-08-26]
- [X] ~~*Edge-trader: Fix a location error*~~ [2026-08-22]
- [X] ~~*Edge-trader: write down integration*~~ [2026-08-03]
- [X] ~~*Edge-trader: Implement vertual trade switch*~~ [2026-07-31]
- [X] ~~*Edge-trader: Draw a SM diagramm*~~ [2026-07-31]
- [X] ~~*Edge-trader: Draw a State diagramm for trades event sourcing*~~ [2026-07-31]
- [X] ~~*Edge-trader: Fix the time value errors*~~ [2026-07-30]
- [X] ~~*Edge-trader: Authenticate both for data and trading on binance*~~ [2026-07-30]
- [X] ~~*Edge-trader: Fix bootup error*~~ [2026-07-27]
- [X] ~~*Edge-trader: create a new container for edge-trader*~~ [2026-07-26]
- [X] ~~*Edge-trader: Create two AWS stack - TradeProxy and EdgeEngine (t3.micro)*~~ [2026-07-26]
- [X] ~~*Signals for historical data*~~ [2026-06-11]
- [X] ~~*Integrate Nautilus with Redis (check streams)*~~ [2026-06-10]
- [X] ~~*Try out NautilusTrader*~~ [2026-04-04]
- [X] ~~*Try Live Stratagy*~~ [2026-04-12]
- [X] ~~*Investigate how to do frontend*~~ [2026-04-12]
- [X] ~~*Deploy on AWS*~~ [2026-05-25]
- [X] ~~*Authenticate on Binance using AWS*~~ [2026-05-27]
- [X] ~~*Remove webhooks*~~ [2026-05-27]
- [X] ~~*Implement Donchian*~~ [2026-05-27]
- [X] ~~*Think how to integrate the API to get the regime*~~ [2026-05-27]
- [X] ~~*Add Reddis*~~ [2026-05-27]
- [X] ~~*Build the Nautilus*~~ [2026-05-30]
- [X] ~~*Build EDGEngine with custom Nautilus*~~ [2026-05-30]
- [ ] Edge-trader: Fix watchtower authentication problem
- [ ] Bug: Solve on_historical_data issue
- [ ] Think how to implement filter over all tickers
- [ ] Write the EdgeBridge service (maybe be integrate it to the Java backend)
- [ ] Intergrate EdgeBridge with the EdgeDesk
- [ ] Implement Filter
- [ ] Implement Yellow list
- [ ] Bug: Fix rolling updates
- [ ] Create a list of newcomers based on Donchian Length

## New Features

- [ ] 2 stratagies at one (ability to choose the stratagy)

## Improvements

- [ ] Do something....

## Scaling

- [ ] Do something....

## Integration with Scanner

- [ ] Do something....

## Testing

- [ ] Do something....

## Performance

- [ ] Do something....

## Bugs

- [ ] Do something....

## Docs

- [ ] Do something....

## Arch

- [ ] Do something....

## Formatting

- [ ] Do something....

## Security

- [ ] Do something....
