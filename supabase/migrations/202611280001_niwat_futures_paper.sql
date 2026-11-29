-- NIWAT-only isolated USD-M Futures Paper portfolio.
-- Production migration is intentionally additive; it does not modify Spot portfolios.
create table if not exists public.blessing_futures_paper_portfolios (
 id uuid primary key default gen_random_uuid(), user_id uuid not null unique references auth.users(id) on delete cascade,
 mode text not null default 'paper' check(mode='paper'), enabled boolean not null default false,
 initial_capital numeric(24,8) not null check(initial_capital>0), wallet_balance numeric(24,8) not null check(wallet_balance>=0),
 available_margin numeric(24,8) not null check(available_margin>=0), realized_pnl numeric(24,8) not null default 0,
 fees_paid numeric(24,8) not null default 0, funding_paid numeric(24,8) not null default 0,
 leverage numeric(8,4) not null default 1 check(leverage=1), risk_per_trade_pct numeric(8,4) not null default .5 check(risk_per_trade_pct=.5),
 max_daily_loss_pct numeric(8,4) not null default 2 check(max_daily_loss_pct=2), max_open_positions integer not null default 3 check(max_open_positions=3),
 updated_at timestamptz not null default now(), created_at timestamptz not null default now()
);
create table if not exists public.blessing_futures_paper_positions (
 id uuid primary key default gen_random_uuid(), portfolio_id uuid not null references public.blessing_futures_paper_portfolios(id) on delete cascade,
 user_id uuid not null references auth.users(id) on delete cascade, symbol text not null check(symbol ~ '^[A-Z0-9]{2,16}USDT$'),
 side text not null check(side in ('long','short')), quantity numeric(30,12) not null check(quantity>0),
 entry_price numeric(24,10) not null check(entry_price>0), mark_price numeric(24,10) not null check(mark_price>0),
 margin numeric(24,8) not null check(margin>0), leverage numeric(8,4) not null default 1 check(leverage=1),
 stop_loss_price numeric(24,10) not null check(stop_loss_price>0), take_profit_price numeric(24,10) not null check(take_profit_price>0),
 liquidation_price numeric(24,10), unrealized_pnl numeric(24,8) not null default 0, entry_fee numeric(24,8) not null default 0,
 status text not null default 'open' check(status in ('open','closed','liquidated')), close_price numeric(24,10),
 realized_pnl numeric(24,8), exit_fee numeric(24,8), close_reason text,
 opened_at timestamptz not null default now(), closed_at timestamptz, updated_at timestamptz not null default now()
);
create unique index if not exists blessing_futures_one_open_symbol on public.blessing_futures_paper_positions(portfolio_id,symbol) where status='open';
create index if not exists blessing_futures_positions_user_status on public.blessing_futures_paper_positions(user_id,status,opened_at desc);
create table if not exists public.blessing_futures_paper_orders (
 id uuid primary key default gen_random_uuid(), portfolio_id uuid not null references public.blessing_futures_paper_portfolios(id) on delete cascade,
 user_id uuid not null references auth.users(id) on delete cascade, position_id uuid references public.blessing_futures_paper_positions(id),
 symbol text not null, side text not null check(side in ('long','short','close_long','close_short','liquidation')),
 quantity numeric(30,12) not null, price numeric(24,10) not null, notional numeric(24,8) not null,
 fee numeric(24,8) not null default 0, funding_fee numeric(24,8) not null default 0, realized_pnl numeric(24,8),
 status text not null default 'filled' check(status in ('filled','rejected')), created_at timestamptz not null default now()
);
create table if not exists public.blessing_futures_paper_funding_ledger (
 id uuid primary key default gen_random_uuid(),
 portfolio_id uuid not null references public.blessing_futures_paper_portfolios(id) on delete cascade,
 user_id uuid not null references auth.users(id) on delete cascade,
 position_id uuid not null references public.blessing_futures_paper_positions(id) on delete cascade,
 symbol text not null,
 funding_timestamp timestamptz not null,
 funding_rate numeric(20,12) not null,
 mark_price numeric(24,10) not null check(mark_price>0),
 funding_fee numeric(24,8) not null,
 created_at timestamptz not null default now(),
 unique(position_id,funding_timestamp)
);
create index if not exists blessing_futures_funding_user_time on public.blessing_futures_paper_funding_ledger(user_id,funding_timestamp desc);

alter table public.blessing_futures_paper_portfolios enable row level security;
alter table public.blessing_futures_paper_positions enable row level security;
alter table public.blessing_futures_paper_orders enable row level security;
alter table public.blessing_futures_paper_funding_ledger enable row level security;
revoke all on public.blessing_futures_paper_portfolios,public.blessing_futures_paper_positions,public.blessing_futures_paper_orders,public.blessing_futures_paper_funding_ledger from anon,authenticated;
grant all on public.blessing_futures_paper_portfolios,public.blessing_futures_paper_positions,public.blessing_futures_paper_orders,public.blessing_futures_paper_funding_ledger to service_role;
insert into public.blessing_futures_paper_portfolios(user_id,initial_capital,wallet_balance,available_margin,leverage,enabled)
select user_id,1500,1500,1500,1,false from public.blessing_dual_portfolios
where user_id='309747da-da38-49b2-a0fa-474ca2b7b6b6' and market='crypto' and mode='paper'
on conflict(user_id) do nothing;

-- RPCs are service-role only. Isolated margin is 1x; orders never reach an exchange.
create or replace function public.blessing_futures_paper_order(p_user_id uuid,p_symbol text,p_side text,p_quantity numeric,p_price numeric,p_stop_loss numeric default null,p_take_profit numeric default null)
returns jsonb language plpgsql security invoker set search_path='' as $$
declare v public.blessing_futures_paper_portfolios%rowtype; vp public.blessing_futures_paper_positions%rowtype;
 n numeric; fee numeric; margin_amt numeric; risk_amt numeric; daily numeric; gross numeric; pnl numeric; order_id uuid;
begin
 if p_user_id is null or p_symbol !~ '^[A-Z0-9]{2,16}USDT$' or p_side not in ('long','short','close_long','close_short') or p_quantity is null or p_quantity<=0 or p_price is null or p_price<=0 then raise exception 'INVALID_FUTURES_ORDER'; end if;
 select * into v from public.blessing_futures_paper_portfolios where user_id=p_user_id for update;
 if not found or v.mode<>'paper' then raise exception 'FUTURES_PAPER_NOT_INITIALIZED'; end if;
 n:=p_quantity*p_price; fee:=n*.0005;
 if p_side in ('long','short') then
  if not v.enabled then raise exception 'FUTURES_PAPER_DISABLED'; end if;
  if p_stop_loss is null or p_take_profit is null or (p_side='long' and not(p_stop_loss<p_price and p_take_profit>p_price)) or (p_side='short' and not(p_stop_loss>p_price and p_take_profit<p_price)) then raise exception 'INVALID_STOP_TP'; end if;
  if exists(select 1 from public.blessing_futures_paper_positions where portfolio_id=v.id and symbol=p_symbol and status='open') then raise exception 'SYMBOL_ALREADY_OPEN'; end if;
  if (select count(*) from public.blessing_futures_paper_positions where portfolio_id=v.id and status='open')>=v.max_open_positions then raise exception 'MAX_OPEN_POSITIONS'; end if;
  margin_amt:=n; risk_amt:=abs(p_price-p_stop_loss)*p_quantity;
  if risk_amt>v.initial_capital*v.risk_per_trade_pct/100 then raise exception 'RISK_PER_TRADE_LIMIT'; end if;
  select coalesce((select sum(o.realized_pnl) from public.blessing_futures_paper_orders o where o.portfolio_id=v.id and o.realized_pnl is not null and o.created_at>=date_trunc('day',now() at time zone 'Asia/Bangkok') at time zone 'Asia/Bangkok'),0)
    + coalesce((select sum(p.unrealized_pnl) from public.blessing_futures_paper_positions p where p.portfolio_id=v.id and p.status='open'),0)
    - coalesce((select sum(f.funding_fee) from public.blessing_futures_paper_funding_ledger f where f.portfolio_id=v.id and f.funding_timestamp>=date_trunc('day',now() at time zone 'Asia/Bangkok') at time zone 'Asia/Bangkok'),0)
    into daily;
  daily:=daily-fee;
  if daily<=-(v.initial_capital*v.max_daily_loss_pct/100) then raise exception 'DAILY_LOSS_LIMIT'; end if;
  if margin_amt+fee>greatest(0,v.available_margin-(v.initial_capital*0.20)) then raise exception 'INSUFFICIENT_MARGIN_OR_20_PERCENT_INITIAL_RESERVE'; end if;
  insert into public.blessing_futures_paper_positions(portfolio_id,user_id,symbol,side,quantity,entry_price,mark_price,margin,leverage,stop_loss_price,take_profit_price,liquidation_price,entry_fee)
  values(v.id,p_user_id,p_symbol,p_side,p_quantity,p_price,p_price,margin_amt,1,p_stop_loss,p_take_profit,case when p_side='long' then p_price*.005 else p_price*1.995 end,fee) returning * into vp;
  update public.blessing_futures_paper_portfolios set available_margin=available_margin-margin_amt-fee,fees_paid=fees_paid+fee,updated_at=now() where id=v.id;
  insert into public.blessing_futures_paper_orders(portfolio_id,user_id,position_id,symbol,side,quantity,price,notional,fee) values(v.id,p_user_id,vp.id,p_symbol,p_side,p_quantity,p_price,n,fee) returning id into order_id;
  return jsonb_build_object('ok',true,'orderId',order_id,'positionId',vp.id,'mode','paper','leverage',1,'margin',margin_amt,'fee',fee);
 end if;
 select * into vp from public.blessing_futures_paper_positions where portfolio_id=v.id and user_id=p_user_id and symbol=p_symbol and status='open' for update;
 if not found or (p_side='close_long' and vp.side<>'long') or (p_side='close_short' and vp.side<>'short') or p_quantity<>vp.quantity then raise exception 'OPEN_POSITION_OR_CLOSE_SIDE_INVALID'; end if;
 gross:=case when vp.side='long' then (p_price-vp.entry_price)*p_quantity else (vp.entry_price-p_price)*p_quantity end;
 pnl:=gross-vp.entry_fee-fee;
 update public.blessing_futures_paper_positions set mark_price=p_price,close_price=p_price,exit_fee=fee,realized_pnl=pnl,unrealized_pnl=0,status='closed',closed_at=now(),updated_at=now(),close_reason='MANUAL' where id=vp.id;
 update public.blessing_futures_paper_portfolios set available_margin=available_margin+vp.margin+gross-fee,wallet_balance=wallet_balance+pnl,realized_pnl=realized_pnl+pnl,fees_paid=fees_paid+fee,updated_at=now() where id=v.id;
 insert into public.blessing_futures_paper_orders(portfolio_id,user_id,position_id,symbol,side,quantity,price,notional,fee,realized_pnl) values(v.id,p_user_id,vp.id,p_symbol,p_side,p_quantity,p_price,n,fee,pnl) returning id into order_id;
 return jsonb_build_object('ok',true,'orderId',order_id,'positionId',vp.id,'mode','paper','realizedPnl',pnl);
end $$;
create or replace function public.blessing_futures_paper_mark(p_user_id uuid,p_position_id uuid,p_price numeric)
returns jsonb language plpgsql security invoker set search_path='' as $$
declare vp public.blessing_futures_paper_positions%rowtype; v public.blessing_futures_paper_portfolios%rowtype; reason text;
begin
 select * into vp from public.blessing_futures_paper_positions where id=p_position_id and user_id=p_user_id and status='open';
 if not found then return jsonb_build_object('ok',true,'missing',true); end if;
 select * into v from public.blessing_futures_paper_portfolios where id=vp.portfolio_id and user_id=p_user_id for update;
 if not found then raise exception 'FUTURES_PAPER_NOT_INITIALIZED'; end if;
 select * into vp from public.blessing_futures_paper_positions where id=p_position_id and user_id=p_user_id and status='open' for update;
 if not found then return jsonb_build_object('ok',true,'missing',true); end if;
 if p_price is null or p_price<=0 then raise exception 'INVALID_MARK_PRICE'; end if;
 update public.blessing_futures_paper_positions set mark_price=p_price,unrealized_pnl=case when side='long' then (p_price-entry_price)*quantity-entry_fee else (entry_price-p_price)*quantity-entry_fee end,updated_at=now() where id=vp.id;
 if vp.side='long' and p_price<=vp.stop_loss_price then reason:='STOP_LOSS'; elsif vp.side='long' and p_price>=vp.take_profit_price then reason:='TAKE_PROFIT';
 elsif vp.side='short' and p_price>=vp.stop_loss_price then reason:='STOP_LOSS'; elsif vp.side='short' and p_price<=vp.take_profit_price then reason:='TAKE_PROFIT';
 elsif vp.side='long' and p_price<=coalesce(vp.liquidation_price,0) then reason:='LIQUIDATION'; elsif vp.side='short' and p_price>=coalesce(vp.liquidation_price,999999999) then reason:='LIQUIDATION'; end if;
 if reason is null then return jsonb_build_object('ok',true,'closed',false,'markPrice',p_price); end if;
 return public.blessing_futures_paper_order(p_user_id,vp.symbol,case when vp.side='long' then 'close_long' else 'close_short' end,vp.quantity,p_price,null,null)||jsonb_build_object('closed',true,'closeReason',reason);
end $$;
revoke all on function public.blessing_futures_paper_order(uuid,text,text,numeric,numeric,numeric,numeric) from public,anon,authenticated;
revoke all on function public.blessing_futures_paper_mark(uuid,uuid,numeric) from public,anon,authenticated;
grant execute on function public.blessing_futures_paper_order(uuid,text,text,numeric,numeric,numeric,numeric) to service_role;
grant execute on function public.blessing_futures_paper_mark(uuid,uuid,numeric) to service_role;
create or replace function public.blessing_futures_paper_settle_funding(
 p_user_id uuid,p_position_id uuid,p_funding_timestamp timestamptz,p_funding_rate numeric,p_mark_price numeric
) returns jsonb language plpgsql security invoker set search_path='' as $
declare vp public.blessing_futures_paper_positions%rowtype;
 v public.blessing_futures_paper_portfolios%rowtype;
 fee numeric; ledger_id uuid;
begin
 if p_user_id is null or p_funding_timestamp is null or p_funding_timestamp>now()+interval '5 minutes'
   or p_funding_rate is null or abs(p_funding_rate)>0.05 or p_mark_price is null or p_mark_price<=0 then
   raise exception 'INVALID_FUNDING_SETTLEMENT';
 end if;
 select * into vp from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id;
 if not found then raise exception 'FUNDING_POSITION_NOT_FOUND'; end if;
 -- Match order RPC lock order: portfolio first, then position.
 select * into v from public.blessing_futures_paper_portfolios
  where id=vp.portfolio_id and user_id=p_user_id and mode='paper' for update;
 if not found then raise exception 'FUTURES_PAPER_NOT_INITIALIZED'; end if;
 select * into vp from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id for update;
 if not found then raise exception 'FUNDING_POSITION_NOT_FOUND'; end if;
 fee:=vp.quantity*p_mark_price*p_funding_rate*case when vp.side='long' then 1 else -1 end;
 insert into public.blessing_futures_paper_funding_ledger(
  portfolio_id,user_id,position_id,symbol,funding_timestamp,funding_rate,mark_price,funding_fee
 ) values(v.id,p_user_id,vp.id,vp.symbol,p_funding_timestamp,p_funding_rate,p_mark_price,fee)
 on conflict(position_id,funding_timestamp) do nothing returning id into ledger_id;
 if ledger_id is null then
  return jsonb_build_object('ok',true,'duplicate',true,'fundingFee',0);
 end if;
 -- Funding is a cash flow: positive fee is paid; negative fee is received.
 -- If free margin cannot cover a debit, fail closed instead of hiding a negative balance.
 update public.blessing_futures_paper_portfolios
  set wallet_balance=wallet_balance-fee,
      available_margin=available_margin-fee,
      funding_paid=funding_paid+fee,updated_at=now()
  where id=v.id;
 return jsonb_build_object('ok',true,'duplicate',false,'fundingFee',fee,'fundingTimestamp',p_funding_timestamp);
end $;
revoke all on function public.blessing_futures_paper_settle_funding(uuid,uuid,timestamptz,numeric,numeric) from public,anon,authenticated;
grant execute on function public.blessing_futures_paper_settle_funding(uuid,uuid,timestamptz,numeric,numeric) to service_role;

