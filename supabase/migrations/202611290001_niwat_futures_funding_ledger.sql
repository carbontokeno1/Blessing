-- Idempotent Binance USD-M funding settlement for the isolated NIWAT Paper portfolio.
create table if not exists public.blessing_futures_paper_funding_ledger (
 id uuid primary key default gen_random_uuid(),
 portfolio_id uuid not null references public.blessing_futures_paper_portfolios(id) on delete cascade,
 user_id uuid not null references auth.users(id) on delete cascade,
 position_id uuid not null references public.blessing_futures_paper_positions(id) on delete cascade,
 symbol text not null,
 funding_timestamp timestamptz not null,
 funding_rate numeric(18,12) not null,
 mark_price numeric(24,10) not null check(mark_price>0),
 quantity numeric(30,12) not null check(quantity>0),
 side text not null check(side in ('long','short')),
 funding_fee numeric(24,8) not null,
 created_at timestamptz not null default now(),
 unique(position_id,funding_timestamp)
);
create index if not exists blessing_futures_funding_user_time
 on public.blessing_futures_paper_funding_ledger(user_id,funding_timestamp desc);
alter table public.blessing_futures_paper_funding_ledger enable row level security;
revoke all on public.blessing_futures_paper_funding_ledger from anon,authenticated;
grant all on public.blessing_futures_paper_funding_ledger to service_role;

create or replace function public.blessing_futures_paper_settle_funding(
 p_user_id uuid,p_position_id uuid,p_funding_timestamp timestamptz,
 p_funding_rate numeric,p_mark_price numeric
) returns jsonb
language plpgsql security definer set search_path='' as $$
declare
 v_portfolio public.blessing_futures_paper_portfolios%rowtype;
 v_position public.blessing_futures_paper_positions%rowtype;
 v_fee numeric;
 v_available_charge numeric;
 v_margin_charge numeric;
 v_ledger_id uuid;
begin
 if p_user_id is null or p_position_id is null or p_funding_timestamp is null
    or p_funding_rate is null or abs(p_funding_rate)>0.05
    or p_mark_price is null or p_mark_price<=0 then
   raise exception 'INVALID_FUNDING_SETTLEMENT';
 end if;
 select * into v_position from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id and status='open' for update;
 if not found then
   return jsonb_build_object('ok',true,'missing',true);
 end if;
 select * into v_portfolio from public.blessing_futures_paper_portfolios
  where id=v_position.portfolio_id and user_id=p_user_id and mode='paper' for update;
 if not found then raise exception 'FUTURES_PAPER_PORTFOLIO_NOT_FOUND'; end if;

 -- Positive funding: longs pay and shorts receive. Negative funding reverses this.
 v_fee:=v_position.quantity*p_mark_price*p_funding_rate*
        case when v_position.side='long' then 1 else -1 end;
 insert into public.blessing_futures_paper_funding_ledger(
  portfolio_id,user_id,position_id,symbol,funding_timestamp,funding_rate,
  mark_price,quantity,side,funding_fee
 ) values (
  v_portfolio.id,p_user_id,v_position.id,v_position.symbol,p_funding_timestamp,
  p_funding_rate,p_mark_price,v_position.quantity,v_position.side,v_fee
 ) on conflict(position_id,funding_timestamp) do nothing
 returning id into v_ledger_id;
 if v_ledger_id is null then
   return jsonb_build_object('ok',true,'duplicate',true);
 end if;

 if v_fee>0 then
   v_available_charge:=least(v_portfolio.available_margin,v_fee);
   v_margin_charge:=v_fee-v_available_charge;
   if v_margin_charge>=v_position.margin then
     raise exception 'FUNDING_EXCEEDS_ISOLATED_COLLATERAL';
   end if;
   update public.blessing_futures_paper_positions
    set margin=margin-v_margin_charge,updated_at=now()
    where id=v_position.id;
   update public.blessing_futures_paper_portfolios
    set available_margin=available_margin-v_available_charge,
        wallet_balance=wallet_balance-v_fee,
        funding_paid=funding_paid+v_fee,updated_at=now()
    where id=v_portfolio.id;
 else
   update public.blessing_futures_paper_portfolios
    set available_margin=available_margin-v_fee,
        wallet_balance=wallet_balance-v_fee,
        funding_paid=funding_paid+v_fee,updated_at=now()
    where id=v_portfolio.id;
 end if;
 return jsonb_build_object('ok',true,'duplicate',false,'fundingFee',v_fee,'ledgerId',v_ledger_id);
end $$;
revoke all on function public.blessing_futures_paper_settle_funding(uuid,uuid,timestamptz,numeric,numeric) from public,anon,authenticated;
grant execute on function public.blessing_futures_paper_settle_funding(uuid,uuid,timestamptz,numeric,numeric) to service_role;
