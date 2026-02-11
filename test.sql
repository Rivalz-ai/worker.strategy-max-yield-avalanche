USE [nc]
GO
/****** Object:  UserDefinedFunction [dbo].[calculate_fee_remote_first_weight_v2]    Script Date: 9/28/2025 10:32:47 AM ******/
SET ANSI_NULLS ON
GO
SET QUOTED_IDENTIFIER ON
GO
ALTER FUNCTION [dbo].[calculate_fee_remote_first_weight_v2] 
(   
   @from_province varchar(5),
    @from_district varchar(10),
	@from_ward varchar(10),
	@to_province varchar(5),
	@to_district varchar(10),
	@to_ward varchar(10),
	@service varchar(10),
	@customer_code varchar(10),
	@weight decimal(20,3),
	@weight_convert decimal(20,3),
	@order_type bigint,
	@no_parcels bigint
)
RETURNS  @rtnTable TABLE 
(
    -- columns returned by the function
	remote_fee int,
    frist_fee int,
    second_fee int
)
AS
BEGIN
	
	if(@order_type=1)--DOC
	begin
		insert into @rtnTable(remote_fee,frist_fee,second_fee) values(3750,0,0)
		--return 15000;
		return 
	end 
	declare @count_from BIGINT
	declare @count_to BIGINT
	declare @tariff_area_id BIGINT
	declare @general_fee BIGINT
	declare @tariff_id BIGINT
	declare @tariff_type BIGINT -- 0: kg-> weight;  1: package -> no_parcels
    --mapping old province code to new province code
    select @from_province=old_province_code, @from_district=old_district_code from nc_master_district where province_code=@from_province and district_code=@from_district
    select @to_province=old_province_code, @to_district=old_district_code from nc_master_district where province_code=@to_province and district_code=@to_district
	   --find to area
    -- 1.---
    select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and b.district_code=@to_district and b.ward_code=@to_ward
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and e.district_code=@to_district and e.ward_code =@to_ward

	if(@count_to is null)
		select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and b.district_code=@to_district and b.ward_code=@to_ward
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and e.district_code=@to_district and (e.ward_code is null or e.ward_code='')
	if(@count_to is null)
		select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and b.district_code=@to_district and b.ward_code=@to_ward
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and (e.district_code is null or e.district_code ='') and (e.ward_code is null or e.ward_code='')
	--//1--

	--2--
    select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and b.district_code=@to_district and (b.ward_code is null or b.ward_code='')
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and e.district_code=@to_district and e.ward_code =@to_ward

	if(@count_to is null)
		select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and b.district_code=@to_district and (b.ward_code is null or b.ward_code='')
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and e.district_code=@to_district and (e.ward_code is null or e.ward_code='')
	if(@count_to is null)
		select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and b.district_code=@to_district and (b.ward_code is null or b.ward_code='')
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and (e.district_code is null or e.district_code ='') and (e.ward_code is null or e.ward_code='')
   --//2--

	--3--
    select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and (b.district_code is null or b.district_code ='') and (b.ward_code is null or b.ward_code='')
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and e.district_code=@to_district and e.ward_code =@to_ward

	if(@count_to is null)
		select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and (b.district_code is null or b.district_code ='') and (b.ward_code is null or b.ward_code='')
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and e.district_code=@to_district and (e.ward_code is null or e.ward_code='')
	if(@count_to is null)
		select @count_to=c.to_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c,nc_tariff d,nc_tariff_area e,nc_tariff_tariff_area f   
							where a.id=c.tariff_id and b.id=c.to_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@to_province and (b.district_code is null or b.district_code ='') and (b.ward_code is null or b.ward_code='')
						    and  d.id=c.tariff_id and e.id=c.from_area and d.customer_code=@customer_code and a.service_code=@service and e.province_code=@from_province and (e.district_code is null or e.district_code ='') and (e.ward_code is null or e.ward_code='')
   --//3--
		
	-- find from area
	select @tariff_area_id=nc_tariff_tariff_area.id,@tariff_id=tariff_id from nc_tariff_tariff_area,nc_tariff where to_area=@count_to 
		and from_area in(select c.from_area  from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c where a.id=c.tariff_id and b.id=c.from_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@from_province and b.district_code=@from_district and b.ward_code=@from_ward)
		and nc_tariff_tariff_area.tariff_id=nc_tariff.id
			and nc_tariff.customer_code=@customer_code
			and nc_tariff.service_code=@service
			and nc_tariff._active=1
	if(@tariff_area_id is null)
		select @tariff_area_id=nc_tariff_tariff_area.id,@tariff_id=tariff_id from nc_tariff_tariff_area,nc_tariff where to_area=@count_to and 
			from_area in (select c.from_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c where a.id=c.tariff_id and b.id=c.from_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@from_province and b.district_code=@from_district	 and (ward_code is null or ward_code='') )
			and nc_tariff_tariff_area.tariff_id=nc_tariff.id
			and nc_tariff.customer_code=@customer_code
			and nc_tariff.service_code=@service
			and nc_tariff._active=1

	if(@tariff_area_id is null)
		select @tariff_area_id=nc_tariff_tariff_area.id,@tariff_id=tariff_id from nc_tariff_tariff_area,nc_tariff where to_area=@count_to 
			and from_area in (select c.from_area from nc_tariff a,nc_tariff_area b,nc_tariff_tariff_area c where a.id=c.tariff_id and b.id=c.from_area and a.customer_code=@customer_code and a.service_code=@service and b.province_code=@from_province and (district_code is null or district_code ='') and (ward_code is null or ward_code=''))
			and nc_tariff_tariff_area.tariff_id=nc_tariff.id
			and nc_tariff.customer_code=@customer_code
			and nc_tariff.service_code=@service
			and nc_tariff._active=1
	if(@tariff_area_id is null)
	begin
		insert into @rtnTable(remote_fee,frist_fee,second_fee) values(-4,-4,-4)
		--return -1;
		return
	end 
    --Get general fee
	select @general_fee=general_surcharge,@tariff_type=type from nc_tariff where id=@tariff_id
	--
	declare @from_weight float
	declare @to_weight float
	declare @total_fee BIGINT
	declare @fee BIGINT
	declare @charge_weight float
	declare @addmore bit
	declare @addmore_weight float
	declare @max_fee BIGINT
	declare @max_w float
	declare @num_cal_fee_in_range BIGINT
	declare @count BIGINT
	declare @frist float
	declare @previous_weight float
	declare @previous_fee BIGINT

	declare @remote_fee bigint 
	declare @first_fee bigint 
	declare @second_fee bigint 
	declare @first_w float
	declare @second_w float
	
	set @first_w=2
	set @second_w=4
	set @first_fee=0 
	set @second_fee=0

	set @count=0
	if(@weight_convert is null)
		set @charge_weight=@weight
	else if(@weight>@weight_convert)
		set @charge_weight=@weight
	else
		set @charge_weight=@weight_convert
	-- if tariff type ==1 package then set @charge_weight=no_parcel
	if(@tariff_type=1)
	begin
		set @charge_weight=@no_parcels
	end
	--round charge_weight
	--declare @dec as decimal(20,3)
	--declare @int as int
	--set @dec=(@charge_weight % 1)
	--set @int=floor(@charge_weight)
	--if(@dec<=0.5)
	--	set @dec=0.5
	--else
	--	set @dec=1

	-- @charge_weight= @int+@dec
	
	--
	set @total_fee=0
	declare @so_nac BIGINT
	set @so_nac=0
	DECLARE cur_fee CURSOR FOR 
		select from_weight,to_weight,fee,addmore,addmore_weight from nc_tariff_fee where tariff_area_id=@tariff_area_id order by nc_tariff_fee.to_weight asc
	OPEN cur_fee;
		FETCH NEXT FROM cur_fee INTO @from_weight, @to_weight, @fee,@addmore,@addmore_weight;

	WHILE @@FETCH_STATUS = 0  
	BEGIN  
		if(@addmore<>1)-- nếu nấc bình thường w >=A and W<=B
		begin
		  set @previous_weight=@to_weight -- giữ lại nấc KL cao theo bảng giá nấc
		  set @previous_fee=@fee 
		  --calculate first weight, second weight
		  if @first_w>=@from_weight and @first_w<=@to_weight
		  begin
			set @first_fee=@fee
		  end 
		  if @second_w>=@from_weight and @second_w<=@to_weight
		  begin
			set @second_fee=@fee
		  end 
		  --
		  if(@charge_weight>=@from_weight and @charge_weight<=@to_weight) -- nếu KL đang xét nằm trong nấc đang xét thì cước = cước nấc đang xét
			begin
				set @total_fee=@fee
				set @charge_weight=@charge_weight-@to_weight
				break -- nếu thỏa không cần tính lũy kế phía sau mà thoát vòng lặp
			end
		  --else--nếu khối lượng đang xét < khối lượng của nấc thì dừng set charge_weight=0 thoát vòng lập
		  --  begin
		  --	set @total_fee=@total_fee+@fee
		  --	set @charge_weight=0
		  -- end 
		end
		else--addmore=1, nếu add thêm mỗi N kg // nấc KL bắt đầu tính lũy kế
		begin
			if(@count=0)--lần đầu chuyển từ nấc bình thường sang nấc lũy kế, set lại phí ban đầu
				begin
					set @total_fee=@previous_fee
					--set @frist=@previous_fee
					set @charge_weight=@charge_weight-@previous_weight
					--set @frist=@charge_weight
					if @second_fee=0
					begin
						set @second_w=@second_w-@first_w
						if @charge_weight<=@second_w --ex: 2.7kg => 2kg đầu tính nấc fixm 0.7kg tính lũy kế
						begin
							set @second_w=@charge_weight
						end 
					end 
				end
			------
			if @second_w<=@to_weight
			begin
				declare @num_cal_fee_in_range_for_second_w int
				if @second_w>@addmore_weight
				begin
					set @num_cal_fee_in_range_for_second_w=ceiling(@second_w/@addmore_weight)
				end 
				else
				begin
					set @num_cal_fee_in_range_for_second_w=1
				end 
				set @second_fee=(@num_cal_fee_in_range_for_second_w*@fee)
			end 
			------
			if(@charge_weight<=@to_weight) -- số kg còn lại sau khi trừ nấc cố định, nếu thuộc nấc lũy kế này thì tính cước lũy kế cộng thêm
				begin
					--set @frist=@to_weight-@from_weight
					-- tính số lần sẽ tính cước
					if (@charge_weight>@addmore_weight)
					    --if(@so_nac=0)
						   begin
							set @num_cal_fee_in_range=ceiling(@charge_weight/@addmore_weight)
						  end
						 --else
						  -- begin
							-- set @num_cal_fee_in_range=ceiling(@charge_weight/@addmore_weight)
						   --end
					else
						set @num_cal_fee_in_range=1
					-- tính cước = số lần * cước của nấc
					set @total_fee=@total_fee+(@num_cal_fee_in_range*@fee)
					break
				end
			else-- tinh cost cho nac cong them nay
			   begin
			     set @num_cal_fee_in_range=ceiling((@to_weight- @from_weight)/@addmore_weight)
				 set @total_fee=@total_fee+(@num_cal_fee_in_range*@fee)
			     set @charge_weight=FLOOR(@charge_weight-(@to_weight-@from_weight))
				 set @so_nac=@so_nac+1
			   end
			set @count=@count+1
		end
		FETCH NEXT FROM cur_fee INTO @from_weight, @to_weight, @fee,@addmore,@addmore_weight;
	END;
	CLOSE cur_fee;
	DEALLOCATE cur_fee
	if(@total_fee=0)
	begin
		insert into @rtnTable(remote_fee,frist_fee,second_fee) values(0,0,0)
		return 
	end	
	else--10% VAT
		begin
			if @general_fee>0
			begin
				set @total_fee=@total_fee+(@total_fee*(cast(@general_fee as float)/cast(100 as float)))
			end
			if @customer_code='501239'
				set @total_fee=@total_fee
			else
				set @total_fee=@total_fee+(@total_fee*0.08)
		end
	--
   
	set @remote_fee=(@total_fee*(cast(25 as float)/cast(100 as float)))
	--insert into @rtnTable(remote_fee,frist_fee,second_fee) values(@remote_fee,@first_fee*@first_w,@second_fee*(@second_w-@first_w))
	if @service<>'EXP'
	begin
		set @first_fee=0
		set @second_fee=0
	end 

	insert into @rtnTable(remote_fee,frist_fee,second_fee) values(@remote_fee,@first_fee,@second_fee)
	return
	
END


