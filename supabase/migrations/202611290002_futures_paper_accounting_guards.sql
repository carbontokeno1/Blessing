-- Correct atomic accounting, initial-capital reserve and full daily-risk guard.
-- Additive BLESSING Futures Paper migration; does not touch Spot or live broker APIs.

alter table public.blessing_futures_paper_funding_ledger
  add column if not exists quantity numeric(30,12);
alter table public.blessing_futures_paper_funding_ledger
  add column if not exists side text;
update public.blessing_futures_paper_funding_ledger l
set quantity=p.quantity, side=p.side
from public.blessing_futures_paper_positions p
where p.id=l.position_id and (l.quantity is null or l.side is null);
alter table public.blessing_futures_paper_funding_ledger alter column quantity set not null;
alter table public.blessing_futures_paper_funding_ledger alter column side set not null;

create or replace function public.blessing_futures_paper_daily_loss_guard()
returns trigger
language plpgsql
security definer
set search_path=''
as $$
declare
  v_portfolio public.blessing_futures_paper_portfolios%rowtype;
  v_day_start timestamptz;
  v_realized numeric;
  v_open_stop_pnl numeric;
  v_funding numeric;
  v_new_stop_pnl numeric;
  v_daily_worst numeric;
begin
  select * into v_portfolio
  from public.blessing_futures_paper_portfolios
  where id=new.portfolio_id and user_id=new.user_id
  for update;
  if not found then raise exception 'FUTURES_PAPER_PORTFOLIO_NOT_FOUND'; end if;

  v_day_start := date_trunc('day',now() at time zone 'Asia/Bangkok') at time zone 'Asia/Bangkok';
  select coalesce(sum(realized_pnl),0) into v_realized
  from public.blessing_futures_paper_orders
  where portfolio_id=new.portfolio_id and realized_pnl is not null and created_at>=v_day_start;

  -- Reserve the full remaining stop-loss risk of every open position, not just
  -- its current mark-to-market loss. Include entry and estimated stop-exit fees.
  select coalesce(sum(
    -abs(entry_price-stop_loss_price)*quantity
    -(entry_price+stop_loss_price)*quantity*0.0005
  ),0) into v_open_stop_pnl
  from public.blessing_futures_paper_positions
  where portfolio_id=new.portfolio_id and status='open';

  select coalesce(sum(funding_fee),0) into v_funding
  from public.blessing_futures_paper_funding_ledger
  where portfolio_id=new.portfolio_id and funding_timestamp>=v_day_start;

  v_new_stop_pnl := -abs(new.entry_price-new.stop_loss_price)*new.quantity
                    -(new.entry_price+new.stop_loss_price)*new.quantity*0.0005;
  v_daily_worst := v_realized+v_open_stop_pnl+v_new_stop_pnl-v_funding;
  if v_daily_worst <= -(v_portfolio.initial_capital*v_portfolio.max_daily_loss_pct/100) then
    raise exception 'DAILY_LOSS_LIMIT_INCLUDES_ALL_OPEN_STOP_RISK_AND_FUNDING';
  end if;
  return new;
end;
$$;
revoke all on function public.blessing_futures_paper_daily_loss_guard() from public,anon,authenticated;
drop trigger if exists blessing_futures_daily_loss_guard on public.blessing_futures_paper_positions;
create trigger blessing_futures_daily_loss_guard
 before insert on public.blessing_futures_paper_positions
 for each row execute function public.blessing_futures_paper_daily_loss_guard();

create or replace function public.blessing_futures_paper_order(
  p_user_id uuid,
  p_symbol text,
  p_side text,
  p_quantity numeric,
  p_price numeric,
  p_stop_loss numeric default null,
  p_take_profit numeric default null
) returns jsonb
language plpgsql
security definer
set search_path=''
as $$
declare
  v public.blessing_futures_paper_portfolios%rowtype;
  vp public.blessing_futures_paper_positions%rowtype;
  v_notional numeric;
  v_fee numeric;
  v_margin numeric;
  v_risk numeric;
  v_daily numeric;
  v_realized numeric;
  v_unrealized numeric;
  v_open_stop_pnl numeric;
  v_new_stop_pnl numeric;
  v_funding numeric;
  v_day_start timestamptz;
  v_gross numeric;
  v_pnl numeric;
  v_order uuid;
begin
  if p_user_id is null or p_symbol !~ '^[A-Z0-9]{2,16}USDT$'
     or p_side not in ('long','short','close_long','close_short')
     or p_quantity is null or p_quantity<=0 or p_price is null or p_price<=0 then
    raise exception 'INVALID_FUTURES_ORDER';
  end if;

  select * into v
  from public.blessing_futures_paper_portfolios
  where user_id=p_user_id and mode='paper'
  for update;
  if not found then raise exception 'FUTURES_PAPER_NOT_INITIALIZED'; end if;

  v_notional := p_quantity*p_price;
  v_fee := v_notional*0.0005;

  if p_side in ('long','short') then
    if not v.enabled then raise exception 'FUTURES_PAPER_DISABLED'; end if;
    if p_stop_loss is null or p_take_profit is null
       or (p_side='long' and not(p_stop_loss<p_price and p_take_profit>p_price))
       or (p_side='short' and not(p_stop_loss>p_price and p_take_profit<p_price)) then
      raise exception 'INVALID_STOP_TP';
    end if;
    if exists(select 1 from public.blessing_futures_paper_positions
              where portfolio_id=v.id and symbol=p_symbol and status='open') then
      raise exception 'SYMBOL_ALREADY_OPEN';
    end if;
    if (select count(*) from public.blessing_futures_paper_positions
        where portfolio_id=v.id and status='open') >= v.max_open_positions then
      raise exception 'MAX_OPEN_POSITIONS';
    end if;

    v_margin := v_notional; -- exactly 1x isolated simulated margin
    v_risk := (abs(p_price-p_stop_loss) + (p_price+p_stop_loss)*0.0005)*p_quantity; -- includes entry and estimated stop-exit fees
    if v_risk > v.initial_capital*v.risk_per_trade_pct/100 then
      raise exception 'RISK_PER_TRADE_LIMIT';
    end if;

    v_day_start := date_trunc('day',now() at time zone 'Asia/Bangkok') at time zone 'Asia/Bangkok';
    select coalesce(sum(realized_pnl),0) into v_realized
    from public.blessing_futures_paper_orders
    where portfolio_id=v.id and realized_pnl is not null and created_at>=v_day_start;
    select coalesce(sum(
      -abs(entry_price-stop_loss_price)*quantity
      -(entry_price+stop_loss_price)*quantity*0.0005
    ),0) into v_open_stop_pnl
    from public.blessing_futures_paper_positions
    where portfolio_id=v.id and status='open';
    select coalesce(sum(funding_fee),0) into v_funding
    from public.blessing_futures_paper_funding_ledger
    where portfolio_id=v.id and funding_timestamp>=v_day_start;
    v_new_stop_pnl := -abs(p_price-p_stop_loss)*p_quantity
                      -(p_price+p_stop_loss)*p_quantity*0.0005;
    v_daily := v_realized + v_open_stop_pnl + v_new_stop_pnl - v_funding;
    if v_daily <= -(v.initial_capital*v.max_daily_loss_pct/100) then
      raise exception 'DAILY_LOSS_LIMIT_INCLUDES_ALL_OPEN_STOP_RISK_AND_FUNDING';
    end if;

    -- Keep 20% of the ORIGINAL 1,500 USDT capital free, not 20% of a shrinking balance.
    if v_margin+v_fee > greatest(0,v.available_margin-(v.initial_capital*0.20)) then
      raise exception 'INSUFFICIENT_MARGIN_OR_INITIAL_CAPITAL_RESERVE';
    end if;

    insert into public.blessing_futures_paper_positions(
      portfolio_id,user_id,symbol,side,quantity,entry_price,mark_price,margin,leverage,
      stop_loss_price,take_profit_price,liquidation_price,entry_fee
    ) values (
      v.id,p_user_id,p_symbol,p_side,p_quantity,p_price,p_price,v_margin,1,
      p_stop_loss,p_take_profit,
      case when p_side='long' then p_price*0.005 else p_price*1.995 end,
      v_fee
    ) returning * into vp;

    update public.blessing_futures_paper_portfolios
    set available_margin=available_margin-v_margin-v_fee,
        fees_paid=fees_paid+v_fee,updated_at=now()
    where id=v.id;

    insert into public.blessing_futures_paper_orders(
      portfolio_id,user_id,position_id,symbol,side,quantity,price,notional,fee
    ) values(v.id,p_user_id,vp.id,p_symbol,p_side,p_quantity,p_price,v_notional,v_fee)
    returning id into v_order;

    return jsonb_build_object(
      'ok',true,'orderId',v_order,'positionId',vp.id,'mode','paper',
      'leverage',1,'margin',v_margin,'fee',v_fee,'initialReserve',
      v.initial_capital*0.20
    );
  end if;

  select * into vp
  from public.blessing_futures_paper_positions
  where portfolio_id=v.id and user_id=p_user_id and symbol=p_symbol and status='open'
  for update;
  if not found then raise exception 'OPEN_POSITION_NOT_FOUND'; end if;
  if (p_side='close_long' and vp.side<>'long')
     or (p_side='close_short' and vp.side<>'short') then
    raise exception 'CLOSE_SIDE_MISMATCH';
  end if;
  if p_quantity<>vp.quantity then raise exception 'CLOSE_FULL_POSITION_ONLY'; end if;

  v_gross := case when vp.side='long'
    then (p_price-vp.entry_price)*p_quantity
    else (vp.entry_price-p_price)*p_quantity end;
  v_pnl := v_gross-vp.entry_fee-v_fee;

  update public.blessing_futures_paper_positions
  set mark_price=p_price,close_price=p_price,exit_fee=v_fee,realized_pnl=v_pnl,
      unrealized_pnl=0,status='closed',closed_at=now(),updated_at=now(),
      close_reason='MANUAL'
  where id=vp.id;

  -- Entry fee was already deducted from free margin at entry. Return margin plus
  -- gross trading P/L less only the exit fee; do not deduct entry fee twice.
  update public.blessing_futures_paper_portfolios
  set available_margin=available_margin+vp.margin+v_gross-v_fee,
      wallet_balance=wallet_balance+v_pnl,
      realized_pnl=realized_pnl+v_pnl,
      fees_paid=fees_paid+v_fee,updated_at=now()
  where id=v.id;

  insert into public.blessing_futures_paper_orders(
    portfolio_id,user_id,position_id,symbol,side,quantity,price,notional,fee,realized_pnl
  ) values(v.id,p_user_id,vp.id,p_symbol,p_side,p_quantity,p_price,v_notional,v_fee,v_pnl)
  returning id into v_order;

  return jsonb_build_object('ok',true,'orderId',v_order,'positionId',vp.id,
    'mode','paper','realizedPnl',v_pnl,'grossPnl',v_gross);
end;
$$;

revoke all on function public.blessing_futures_paper_order(uuid,text,text,numeric,numeric,numeric,numeric)
  from public,anon,authenticated;
grant execute on function public.blessing_futures_paper_order(uuid,text,text,numeric,numeric,numeric,numeric)
  to service_role;


-- Mark-to-market includes entry and estimated exit fees so equity and daily risk
-- do not understate the cost of closing an open trade.
create or replace function public.blessing_futures_paper_mark(
 p_user_id uuid,p_position_id uuid,p_price numeric
) returns jsonb
language plpgsql security definer set search_path='' as $$
declare
 vp public.blessing_futures_paper_positions%rowtype;
 v_portfolio public.blessing_futures_paper_portfolios%rowtype;
 reason text;
begin
 if p_user_id is null or p_position_id is null or p_price is null or p_price<=0 then
  raise exception 'INVALID_MARK_PRICE';
 end if;
 -- Keep the global lock order consistent: portfolio first, then position.
 select * into vp from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id;
 if not found then return jsonb_build_object('ok',true,'missing',true); end if;
 select * into v_portfolio from public.blessing_futures_paper_portfolios
  where id=vp.portfolio_id and user_id=p_user_id and mode='paper' for update;
 if not found then raise exception 'FUTURES_PAPER_PORTFOLIO_NOT_FOUND'; end if;
 select * into vp from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id and status='open' for update;
 if not found then return jsonb_build_object('ok',true,'missing',true); end if;
 update public.blessing_futures_paper_positions
 set mark_price=p_price,
     unrealized_pnl=case when side='long'
       then (p_price-entry_price)*quantity-entry_fee-(p_price*quantity*0.0005)
       else (entry_price-p_price)*quantity-entry_fee-(p_price*quantity*0.0005)
     end,
     updated_at=now()
 where id=vp.id;
 if vp.side='long' and p_price<=vp.stop_loss_price then reason:='STOP_LOSS';
 elsif vp.side='long' and p_price>=vp.take_profit_price then reason:='TAKE_PROFIT';
 elsif vp.side='short' and p_price>=vp.stop_loss_price then reason:='STOP_LOSS';
 elsif vp.side='short' and p_price<=vp.take_profit_price then reason:='TAKE_PROFIT';
 elsif vp.side='long' and p_price<=coalesce(vp.liquidation_price,0) then reason:='LIQUIDATION';
 elsif vp.side='short' and p_price>=coalesce(vp.liquidation_price,999999999) then reason:='LIQUIDATION';
 end if;
 if reason is null then
  return jsonb_build_object('ok',true,'closed',false,'markPrice',p_price);
 end if;
 return public.blessing_futures_paper_order(
  p_user_id,vp.symbol,
  case when vp.side='long' then 'close_long' else 'close_short' end,
  vp.quantity,p_price,null,null
 ) || jsonb_build_object('closed',true,'closeReason',reason);
end;
$$;
revoke all on function public.blessing_futures_paper_mark(uuid,uuid,numeric)
 from public,anon,authenticated;
grant execute on function public.blessing_futures_paper_mark(uuid,uuid,numeric)
 to service_role;
