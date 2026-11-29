-- Finalize the isolated NIWAT USD-M Futures Paper account.
-- Additive and idempotent; does not touch Spot portfolios or live broker APIs.
create or replace function public.blessing_futures_paper_settle_funding(
 p_user_id uuid,p_position_id uuid,p_funding_timestamp timestamptz,
 p_funding_rate numeric,p_mark_price numeric
) returns jsonb
language plpgsql security definer set search_path='' as $$
declare
 v_position public.blessing_futures_paper_positions%rowtype;
 v_portfolio public.blessing_futures_paper_portfolios%rowtype;
 v_fee numeric;
 v_ledger_id uuid;
begin
 if p_user_id is null or p_position_id is null or p_funding_timestamp is null
    or p_funding_timestamp>now()+interval '5 minutes'
    or p_funding_rate is null or abs(p_funding_rate)>0.05
    or p_mark_price is null or p_mark_price<=0 then
  raise exception 'INVALID_FUNDING_SETTLEMENT';
 end if;
 -- Lock order is always portfolio first, then position, matching the order RPC.
 select * into v_position from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id;
 if not found then return jsonb_build_object('ok',true,'missing',true); end if;
 select * into v_portfolio from public.blessing_futures_paper_portfolios
  where id=v_position.portfolio_id and user_id=p_user_id and mode='paper' for update;
 if not found then raise exception 'FUTURES_PAPER_PORTFOLIO_NOT_FOUND'; end if;
 select * into v_position from public.blessing_futures_paper_positions
  where id=p_position_id and user_id=p_user_id and status='open' for update;
 if not found then return jsonb_build_object('ok',true,'missing',true); end if;
 if p_funding_timestamp<v_position.opened_at then
  raise exception 'FUNDING_PRECEDES_POSITION_OPEN';
 end if;

 -- Positive funding is paid by longs; negative funding is received.
 -- Adjust isolated margin and wallet once; never consume the free-margin reserve.
 v_fee:=v_position.quantity*p_mark_price*p_funding_rate*
        case when v_position.side='long' then 1 else -1 end;
 insert into public.blessing_futures_paper_funding_ledger(
  portfolio_id,user_id,position_id,symbol,funding_timestamp,funding_rate,
  mark_price,quantity,side,funding_fee
 ) values (
  v_portfolio.id,p_user_id,v_position.id,v_position.symbol,p_funding_timestamp,
  p_funding_rate,p_mark_price,v_position.quantity,v_position.side,v_fee
 ) on conflict(position_id,funding_timestamp) do nothing returning id into v_ledger_id;
 if v_ledger_id is null then
  return jsonb_build_object('ok',true,'duplicate',true,'fundingFee',0);
 end if;
 if v_fee>0 and v_fee>=v_position.margin then
  raise exception 'FUNDING_EXCEEDS_ISOLATED_COLLATERAL';
 end if;
 update public.blessing_futures_paper_positions
  set margin=margin-v_fee,updated_at=now() where id=v_position.id;
 update public.blessing_futures_paper_portfolios
  set wallet_balance=wallet_balance-v_fee,
      funding_paid=funding_paid+v_fee,updated_at=now()
  where id=v_portfolio.id;
 return jsonb_build_object('ok',true,'duplicate',false,'fundingFee',v_fee,
  'ledgerId',v_ledger_id,'isolatedMarginAfter',v_position.margin-v_fee);
end;
$$;
revoke all on function public.blessing_futures_paper_settle_funding(uuid,uuid,timestamptz,numeric,numeric)
 from public,anon,authenticated;
grant execute on function public.blessing_futures_paper_settle_funding(uuid,uuid,timestamptz,numeric,numeric)
 to service_role;

-- Seed the owner account directly; the prior migration incorrectly depended on
-- an existing Dual/Spot portfolio and therefore left this dedicated account absent.
insert into public.blessing_futures_paper_portfolios(
 user_id,mode,enabled,initial_capital,wallet_balance,available_margin,
 leverage,risk_per_trade_pct,max_daily_loss_pct,max_open_positions
)
select id,'paper',false,1500,1500,1500,1,0.5,2,3
from auth.users where id='62835b65-13eb-4d99-9647-c4b22bd61ef3'
on conflict(user_id) do nothing;
