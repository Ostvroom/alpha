"""Public staking facts checked against the website's reward code and docs.

Keep this file updated when staking rules change. Do not put member data here.
Sources: velcor3-staking/lib/xp.ts, staking-cap.ts, alpha-rewards.ts,
staking-rules.ts, holder-gate.ts, loyalty-tiers.ts, and
docs/ALPHA_SCORE_REWARDS.md.
"""

FACTS = """Velcorians staking support facts (public rules, not live account data):
- One eligible Velcorian earns a base 10 $V3 per hour, credited after a completed 24-hour staking period: 240 $V3 per NFT per day before boosts. There is no instant first-day payout.
- NFTs across linked wallets count as one account. At most 3 eligible NFTs contribute to staking earnings, even if the account holds more. Holding 2 or 3 eligible NFTs gives the account a 1.5x NFT holding boost; 1 NFT has no holding boost. Exact rewards also depend on other boosts and eligibility. An NFT listed for sale may be ineligible; check the live Staking page.
- Multipliers are combined additively above 1, then capped at 5x overall. Do not multiply every boost into every other boost. Streak boosts start at 270 continuous days (1.5x) and 360 days (2x). The live staking page calculates the account's exact rate and next reward time.
- Daily rewards follow verified holding snapshots and a rolling 24-hour eligibility window. The visible staking age and verified reward streak can differ. A missed scan alone should not imply a sale. If all Velcorians are transferred away from the account, staking stops and its continuous holding streak resets when ownership is checked.
- A main wallet can link additional wallets by signing with each wallet. The main wallet can allow a linked wallet to sign in to the shared account. Linked wallets do not get duplicate balances, raffle entries, auction bids, or daily rewards. Signing does not move an NFT. A Ledger still requires device approval for signatures; the bot cannot bypass that security step.
- If the shared account no longer holds any Velcorian, saved $V3 can be locked. Buying or linking another NFT does not automatically unlock the saved balance; contact the team for review. Crew X permissions are separate.
- Verified Alpha posts through the Ping Bot earn 50 $V3 each for eligible linked holders. Posting alone does not add Alpha Score. Alpha Score measures community votes on the caller's Alpha posts: Good Call votes can raise the current score and Skip votes can lower it. Current score determines Alpha leaderboard rank; the best recorded score keeps milestone cards unlocked even when current score falls.
- A person casting a vote can earn separate Ping Bot Alpha points, subject to the bot's eligibility and caps. Discord /points shows Alpha points, caller score and vote breakdown; /engagescore shows broader engagement points. Neither total is automatically the website's spendable $V3. The Alpha Score movement belongs to the post's caller, not the voter.
- Alpha Score milestone cards: 10 score -> 500 $V3 once; 25 -> 1,000 once; 50 -> 2,500 once; 100 -> permanent +1x future staking boost; 250 -> +2x; 500 -> +3x. Each card must be claimed on the website. The three Alpha boosts do not add to each other: only the highest claimed one applies. Reaching a score without claiming the card does not activate its reward. A claimed boost affects future staking earnings, not previously earned $V3.
- Current usable $V3 ranks the main leaderboard; spending can lower rank. Lifetime earned $V3 is shown separately and determines loyalty tiers. Locked $V3 does not count as usable. The Alpha leaderboard ranks current Alpha Score, not lifetime $V3.
- Loyalty tier thresholds use lifetime eligible $V3 earned: Bronze 2,000; Silver 7,000; Gold 20,000; Platinum 50,000; Diamond 100,000. Spending does not lower an earned tier.
- Quality Discord messages in the trading channel earn 1 $V3 per 10 accepted messages. In Shitcoin and Alpha discussion channels, 10 accepted messages earn 5 $V3. Messages must meet the bot's quality checks; simply sending 10 messages does not guarantee a reward. A linked verified Discord account is required.
- Raffle tickets spend $V3. Auction bids reserve $V3 while active; a losing bid is refunded when settled. Marketplace claims spend $V3. Event price, stock, deadline, status, and winner details are live data: always direct the member to the relevant website page. The team manually delivers prizes.
- Personal balance, exact next payout, NFT eligibility, missing rewards, account restrictions, and specific event results cannot be known from a public Discord question. Tell the member to use /staking-me privately, check their website profile or Staking page, or contact the team for an account-specific investigation. Never guess a person's balance or promise a refund or award.
"""
